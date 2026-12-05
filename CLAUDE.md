# PBIxtractor — Claude Context

## Project Overview
PBIxtractor generates documentation for Power BI reports. It reads a `.pbix` (report
layout) plus the semantic model (`.bim`, TMDL folder or the .pbix itself, read directly in
Python on any OS) and writes
Excel workbooks
with a visual inventory per page, filters, colour-coded DAX, relationships (PNG graph),
measure dependencies, unused columns/measures, model tables/columns (sources, storage mode),
Best Practice Analyzer results, and row counts/sizes from the .pbix or the Power BI service.

Owner reviews and commits everything — **never run `git commit` / `git push`**.

## Stack
- Python ≥3.11, packaged with `uv` (src-layout, setuptools backend), version in
  `pyproject.toml` **and** `src/pbixtractor/__init__.py` (keep in sync)
- Two installs (2.1.0, the core/UI split): a plain `pbixtractor` is the library - pandas,
  xlsxwriter, matplotlib, networkx, pyyaml, pydantic, sqlglot, azure-identity, pbixray, regex -
  and runs `extract`, Fabric / DevOps with a service principal or a credential passed in;
  `pbixtractor[ui]` adds nicegui and fastapi (the web UI) and lists msal and msal-extensions
  (the browser sign-in, the accounts); `dev` = `[ui]` + the test/lint tools. Only web_ui,
  web_rules, web_sources, web_config and theme import NiceGUI/FastAPI, and azure_auth imports
  msal only inside functions: tests/test_core_boundary.py blocks the `[ui]` modules in a
  subprocess and checks that every other module imports, `extract` works and the web UI /
  `account` print cli.UI_EXTRA_MESSAGE (exit 2). azure-identity itself depends on msal +
  msal-extensions, so a library install still has them (the browser sign-in and `account` work
  there; the message for them is only a safety net, spec core-split S-8). Not on PyPI (S-9):
  every install hint uses the git URL, `pbixtractor.UI_EXTRA_INSTALL` in `__init__.py` =
  `pip install "pbixtractor[ui] @ git+https://github.com/MackanT/PBIxtractor@v<__version__>"`,
  defined once (cli.UI_EXTRA_MESSAGE and azure_auth's ApiError are built from it; never the bare
  `pip install "pbixtractor[ui]"`, which would reach PyPI).
- NiceGUI (>=3.0, `[ui]`) web UI on http://localhost:8081 (`web_ui.py`, default).
  The DearPyGUI desktop UI (extractor.py, --ui/--test) was removed on 2026-09-29.
- pandas, xlsxwriter (rich-text cells), networkx + matplotlib (relationship PNG)
- pydantic for row models (the jsonpath-ng dependency was removed 2026-09-30: nothing used it)
- regex (PyPI) for custom rules' `matches` only: a timeout per search (bpa_custom.MATCH_TIMEOUT);
  the built-in rules keep `re`
- All analysis is Python, on every OS: the Best Practice Analyzer is bpa.py (all 71 rules of
  data/BPARules.json), exact DAX dependencies dax_parser.py, `documentation.tsv` is written by
  semantic_model.write_documentation_tsv() (DAX formatted offline by dax_format.py: measures and
  calculated columns). Statistics come from the .pbix or the Power BI service (statistics.py).
  A run never uses Tabular Editor or Power BI Desktop (removed 2026-10-30, python-analysis
  ticket 08). The old options `--no-tabular-editor` / `--tabular-editor-tsv` and
  ExtractionOptions.tabular_editor_analysis / .tabular_editor_tsv are still accepted (hidden from
  `--help`) and only print / log one note (pipeline.TABULAR_EDITOR_NOTE).
- Developer check only (optional): Tabular Editor 2 CLI (≥2.29; Windows, or Wine on Linux - the
  steps are in tools/compare_tabular_editor.py's docstring), via tabular_editor.py: used by
  tools/compare_tabular_editor.py and the tests marked `tabular_editor` (skipped when TE is not
  found), never by the program.
- sqlglot (native SQL in partitions), msal + msal-extensions (listed in `[ui]`, brought by
  azure-identity anyway: Fabric / DevOps browser sign-in, account list, token cache),
  azure-identity (only EnvironmentCredential: a service principal)

## Running
Machine-specific notes (working clone, real test reports, what was verified on which report)
live in the gitignored `CLAUDE.local.md`: the repo is public, so client report names and local
paths never go into tracked files. Don't work in a OneDrive folder (it breaks uv hardlinks and
git reflog writes).
```powershell
uv run --frozen pbixtractor             # web UI (NiceGUI) on :8081, opens the browser
uv run --frozen pbixtractor web --port 8090 --no-browser
uv run --frozen pbixtractor extract "C:\...\Sales.pbix" [--model X.bim] [-o out]
uv run --frozen --extra dev pytest -q   # tests (`--with pytest` does NOT work here: å in path)
.venv\Scripts\python.exe -m pytest -q -m "not tabular_editor"   # without the slow real-TE tests
# Plain `uv sync` installs only the library (no web UI, pytest or ruff): always
# `uv sync --extra dev` (dev includes the `[ui]` extra)

# Optional smoke test against a real report kept outside the repo (never commit client data)
$env:PBIXTRACTOR_SAMPLE_PBIX = "C:\...\<real report>.pbix"
```
Output goes to `./output/<report name>/` (CWD-relative, gitignored) unless `-o` / the UI's output
folder says otherwise. The model is auto-found (`find_model_for_report`): a .pbix with its own
model IS the model (pbix_model.py, no .bim needed; preferred over a sibling .bim, which can be
older/newer than the report); else `<name>.bim`, then the PBIP model folder from `<name>.Report/definition.pbir`
(`datasetReference.byPath`), `<name>.SemanticModel`, `<name>.Dataset` - each as model.bim or
TMDL `definition/`. A live-connected .pbix (no model inside) gets its published model from
Fabric (pbix_model.live_connection → fabric.fetch_connected_model; sign-in, Contributor on the
model). `extract` exits 2
when there is none. The model is read from the `.bim` / TMDL on every run; a
`documentation.tsv` is written on every run (TE2 ExportProperties format; measures and
calculated columns formatted offline by dax_format.py, everything else as in the model).
Real test reports are local only (never commit; this PC's list: `CLAUDE.local.md`; on another
machine, list its reports in `Input/regression.json`, see "Refactoring safety net").
For the developer check only: Tabular Editor 2 is usually installed at
`C:\Program Files (x86)\Tabular Editor\` (`tabular_editor.find_tabular_editor()`; extra folders in
`Input/TabularEditorLocations.txt`); under Wine, see tools/compare_tabular_editor.py's docstring.

Git: only read-only commands (status/diff/log). **No commit, push or `git stash`** — the owner
reviews and commits everything. Compare against baselines with `tools/regress.py` instead.
The owner likes one commit per logical part: when a change spans parts, prepare `.patch` files
per part (verified by applying them in order to a `git archive HEAD` copy and running the tests
after each) and hand over `git apply --cached <part>.patch` + `git commit -m ...` commands;
when every file belongs to one part, plain `git add <files>` lists are enough. Staging is only
done on request.

## Architecture
```
src/pbixtractor/
  cli.py            argparse: no command → web UI; `web [--port] [--no-browser]`;
                    `account list | add [--tenant X] | use <n|name> | remove <n|name>`
                    (azure_auth; use = find_account (part of a name), remove = find_account(
                    exact=True): number / key / whole user, tenant name, tenant id or label;
                    add prints a failed tenant listing (on_warning) once as "WARNING: ..." on
                    stderr, exit 0 - a logger filter keeps Python's last-resort handler from
                    printing it again; list = one account_snapshot(), numbered labels, *
                    active, notes for unencrypted tokens / a service principal; errors (also
                    "Removed X, but could not delete the tokens ...") → "ERROR: ..." + exit 1);
                    `devops list ORG [PROJECT [REPO]] [--history PATH]`, `devops fetch URL
                    [--ref branch|tag:x|commit:x] [-o]`;
                    `extract [report | --fabric WS/REPORT | --devops URL [--ref]] [--tenant] [--model] [-o] [--name]
                    [--all-reports] [--all-workspaces] [--also REPORT] [--catalog FOLDER]
                    [--no-service-statistics]
                    [--description-tag] [--bpa-rules FILE] [--no-log-file] [-q]` (exit 0
                    ok/warnings, 1 error,
                    2 no model/bad args); `fabric list [WS]`, `fabric fetch WS/REPORT [-o]`
                    (default download folder output/_fabric/<ws>; with extract -o: <o>/source);
                    `catalog list|remove|rebuild FOLDER [KEY]`; `catalog add FOLDER [FILE ...] |
                    --fabric-workspace WS [...] [--all-workspaces] | --devops REPO_URL [--ref]
                    [--only NAME ...] [--list] [-o ROOT]
                    [--no-service-statistics] [--bpa-rules FILE] [--no-log-file] [-q]`
                    (batch.py; BatchSettings.bpa_rules; .bim files among
                    FILE are models; a ?path= in the repo URL limits it to a folder; --only =
                    batch.select (model or report name, wildcards); --list = plan only; exit 1 if
                    any model failed). `--ref` was `--version` (still
                    accepted); top-level `pbixtractor --version` prints the program version.
                    Fetch errors (ApiError/ValueError/OSError) → "ERROR: ..." + exit 1; anything
                    else keeps its traceback on purpose (a bug).
                    Without the `[ui]` extra: no command / `web` (and `account` where msal is
                    missing) print UI_EXTRA_MESSAGE on stderr + exit 2 (ui_extra_missing():
                    only a `ModuleNotFoundError` of UI_EXTRA_MODULES (its name exactly); any
                    other import error, e.g. "cannot import name X from 'nicegui'" (installed
                    but broken), keeps its traceback). UI_EXTRA_MESSAGE = "This needs the web
                    UI and browser sign-in parts: <UI_EXTRA_INSTALL>" (the git URL at
                    v<__version__>).
                    Old options, hidden (help=argparse.SUPPRESS), still accepted: extract
                    --no-tabular-editor / --tabular-editor-tsv, catalog add --no-tabular-editor;
                    each prints "Note: <pipeline.TABULAR_EDITOR_NOTE>." on stderr, changes
                    nothing (exit codes as before). Neither EXAMPLES nor the help names Tabular
                    Editor.
  pipeline.py       The orchestration, no globals: run_extraction(ExtractionOptions,
                    progress(step, fraction), on_log(level, msg)) → ExtractionResult(status
                    success|warnings|error, message, files {workbook, data_workbook, json,
                    lineage, graph, tsv[, model, log]}, logs, documentation, report_json,
                    seconds). tsv = <out>/documentation.tsv on every run (write failure → warning).
                    Steps: model → exact DAX dependencies (dax_parser.model_dependencies,
                    always; a crash = a bug → warning + None = text matching) → statistics
                    (the service's when service_model / fabric_source.json apply, else the
                    .pbix's, else none; measure data types from the .pbix metadata; the service
                    queries use FabricClient(credential=ExtractionOptions.credential), an object
                    with get_token(scope) - None = read_service_statistics' own client, i.e.
                    get_credential(); it is the only service client a run builds) → Python BPA
                    (bpa.run_bpa on every run, using those statistics, plus
                    the custom rules of ExtractionOptions.bpa_rules (None = bpa_custom.
                    USER_RULES_PATH if it exists; a given file that is missing → warning; each
                    RuleFile error → one WARNING "Custom model quality rule <id>: <problem>") →
                    (violations, not_checked) → build_documentation(bpa_violations=,
                    bpa_not_checked=); a crash → warning + (None, [])) →
                    dataset →
                    ReportExtractor → build_documentation → graph → workbooks → JSON + lineage.
                    No Tabular Editor, no subprocess, no process scan (tested with subprocess.run
                    and find_tabular_editor raising). ExtractionOptions.tabular_editor_analysis=
                    False / tabular_editor_tsv=True (old options, D8) only log one INFO
                    TABULAR_EDITOR_NOTE. BatchSettings keeps both fields, unused.
                    One run at a time (_RUN_LOCK: shared logger/Excel); any captured WARNING
                    or worse → "warnings" (+ logs/log_data_<date>_<time>.txt, never
                    overwritten); INFO notes only go into result.logs.
                    ReportReadError (encrypted/unreadable report) → error without traceback.
                    report_name(), find_model_for_report(), model_name().
  report_extractor.py CONFIG = config.load_config() (RuntimeError on failure; importing never
                    exits the process) → visual_mapper, visual_type_list, known_functions;
                    ReportExtractor (readers.read_report → ReportContext + PageExtractor);
                    extract_reports(paths) for model mode.
  web_config.py     How the web UI is hosted: WebConfig(prefix, output_root, storage_prefix,
                    local_machine, embedded, access, bpa_rules) in web_config.CONFIG (read it via the module - configure()
                    replaces it); url(), output_root(), stored_choices() (app.storage.general behind
                    a key prefix). Stand-alone = defaults; web_ui.register() sets the embedded ones.
                    bpa_rules = the custom rules file every run from the page passes as
                    ExtractionOptions.bpa_rules (None: the server account's user file).
  web_ui.py         NiceGUI app, stand-alone and embeddable (docs/EMBEDDING.md):
                    register(prefix="/pbixtractor", output_root, storage_prefix="pbixtractor.",
                    local_machine=False, access, bpa_rules=None) for a host app, then build_page() inside the host's page
                    (no header/rail/theme/host check of ours; routes under the prefix; a catalog
                    link on the page). local_machine=False hides everything acting on the server's
                    machine: path inputs + PathPicker,
                    output/catalog folder inputs (and never stores catalog_dir), "Open folder";
                    uploads fill the hidden inputs. _THEME_SYNC script: embedded lineage iframes
                    follow body.body--dark by postMessage (any host). Stand-alone: start() →
                    configure() defaults + register_routes() + host check + ui.run(index);
                    index() = apply_theme + _build_shell() (pine header + 60px icon rail, menu toggles
                    labels, light/dark toggle remembered in stored_choices; Catalog rail entry
                    once a catalog exists) + build_page() (report/model/output inputs, server-side
                    PathPicker dialog, options: service statistics, log file, catalog,
                    description tag) → run_extraction in
                    run.io_bound; progress/log via a queue drained by ui.timer. Results:
                    stat cards, download buttons, tabs Lineage (iframe of <name>_lineage.html
                    served by /files/{token}/{name}; token → output folder, 404 outside it),
                    Model quality (BPA per rule), Unused, Bookmarks, Log. start() =
                    register_routes() + ui.run(index, reload=False). Local tool: binds
                    127.0.0.1, no auth. Unmatched URLs get the root page (HTTP 200).
                    Local files: the drop zone (ui.upload, "+") is the way in - it copies
                    .pbix/.bim to output/_uploads/ (browsers never expose a dropped file's path);
                    selection() shows "Report: <chips> · Model: inside the report / <x>.bim /
                    published (Fabric when you run) / not found" (_model_status). Path fields +
                    PathPicker sit in a collapsed "Use files on this PC instead" expansion (local
                    only: PBIP folders cannot be uploaded); the output folder is under Options.
                    RLS: a notice under the status, an "RLS roles" tile and a Security tab when the
                    model has roles (also in the lineage viewer header/table details and the
                    catalog card/model: entry["rls"]). Files arriving within DROP_SECONDS (30)
                    of each other are one drop: several reports + one model → model mode (chips
                    "Documented together", removable); several models → a batch (drop_plan() =
                    batch.plan_files; selection() says "N models: each is documented separately"
                    before the run). Batches (also the ticked models of Fabric "Whole workspaces" / DevOps
                    "Whole repository": panel.selected_jobs()) run via run_batch():
                    _batch_results() = summary + one live row per model (Waiting/Running/Done/
                    Failed/Skipped + reason), Details = that model's full result re-read from its
                    JSON (_render_result), lineage in a new tab, "Open catalog"; "Stop after this
                    model" button; always adds to the catalog folder (Options; default
                    output/_catalog); outputs under output_root()/<name>. start() opens a browser tab only if no
                    tab connects within BROWSER_GRACE_SECONDS (7 s): after a restart the old
                    tab reconnects and reloads by itself, so no duplicate tabs.
                    Security (it is a local server, but browsers can reach it): add_host_check()
                    middleware answers 421 unless Host is 127.0.0.1/localhost/::1 (DNS
                    rebinding); /files and /catalog pages get CSP `sandbox allow-scripts
                    allow-popups allow-downloads` (opaque origin: generated pages cannot call
                    the app); /catalog serves only catalog.html, catalog.json and
                    models/<key>/<file> (checked on the resolved path); logs render as escaped
                    text (_log_text), uploads capped at MAX_UPLOAD_BYTES (2 GB).
                    One download + run at a time across tabs (_JOB_LOCK; a second tab shows
                    "Waiting for a run in another tab"). "Create documentation" is enabled only
                    by show_run_button(): disabled for this tab's whole start_run (running) and,
                    whatever the source, while a sign-in is going on in the process
                    (sign_in_going_on() = the tab's AccountState.pending(), or
                    web_sources.sign_in_pending() without one; it follows
                    AccountState.on_sign_in), with "Waiting for sign-in in your
                    browser…" next to it (marker run_sign_in). start_run still refuses with
                    "Finish the sign-in in your browser first" then (the safety net; checked
                    before and after taking _JOB_LOCK). Account control (stand-alone only):
                    build_page makes one web_sources.AccountState(busy=_JOB_LOCK.locked) for
                    both panels (embedded: none, no control); register() calls
                    azure_auth.allow_browser_login(False) (only a service principal signs in
                    there), start() leaves it allowed. No Tabular Editor or Power BI Desktop
                    parts (removed in python-analysis ticket 08b: no folder field, no TE
                    switches, no found/Desktop status card): runs and batches leave
                    tabular_editor_analysis / _tsv at their defaults, so no TABULAR_EDITOR_NOTE;
                    choices an older version stored for them are ignored, never written.
                    Catalog option (switch + folder, default output/_catalog, remembered via
                    stored_choices()); header link "Catalog" → /catalog/.
                    Rules page (stand-alone only; start() → register_app_pages() adds
                    ui.page("/rules") = rules_index() (not register_routes: NiceGUI's test
                    teardown unloads every page function's module, so tests register a wrapper) = theme + _build_shell(active="/rules") +
                    web_rules.build_rules_page(); rail entry "Model quality rules" (icon rule,
                    marker nav_rules); embedded: no route, no entry). Every run passes
                    web_config.CONFIG.bpa_rules (single: ExtractionOptions, batch: BatchSettings).
                    After each successful run (in its thread: _run_and_remember; batch: per
                    outcome) web_rules remembers the model for "Test".
  web_rules.py      The "Model quality rules" page (build_rules_page): error banner when
                    load_rule_file reports problems (a save while the file has them asks "This
                    removes the rules that could not be read"), the 71 built-ins with a search and
                    a switch "On" each (off = id under disabled, saved at once), custom rules with
                    Add / edit / delete (confirmed) and a form dialog (id, name, category, severity,
                    description, scope; condition rows + optional any group: property choices =
                    bpa_custom.PROPERTIES for the scope, ops = OPS, value hidden for ops without
                    one, comma list for `in`). Save = validate_rule + unique id (form_errors),
                    then save(change) (D31): apply_change() reads the file fresh and applies only
                    this one Change - add_rule (refused if the id exists now), replace_rule(id)
                    (re-added if deleted meanwhile; refused onto another rule's id),
                    delete_rule_id (gone = nothing to do), switch_builtin(id, on) (already so =
                    nothing to do) - then save_rule_file(USER_RULES_PATH) and show() re-renders
                    from the file (other tabs' saves and hand edits are kept). Cancel on the
                    confirmation = show() from the file, which puts the switch back; the change
                    event that emits finds the file in that state already (no save, no second
                    dialog; no "reverting" flag: NiceGUI runs async handlers later). Embedded
                    (web_config.CONFIG.embedded) web_ui remembers no model (D27). "Test" = evaluate_rule on the
                    form's unsaved rule in run.io_bound against the last run (remember_run(name,
                    model, statistics) / remember_model_file(name, path): batch outcomes carry no
                    model, so it is read again from its file - service statistics are then
                    missing); disabled with "Run a documentation first" before any run; shows
                    "N findings on <model>" + the first 50 objects. Bound selects must not
                    refresh their own container in on_change (a rebuilt bound select fires it
                    again: endless loop) - visibility is toggled instead.
  theme.py          Visual style ("field-station", shared with the data-platform web UI that
                    PBIxtractor will be embedded in): colour tokens (sap accent, copper = the one
                    primary action/attention, rust/lichen/glacier status, bone/bark grounds),
                    theme_css(accent) (header+rail band = darken(accent, .55)), apply_theme()
                    (stand-alone only - embedded pages reuse the host's identical class names),
                    serve_fonts() at /pbixtractor-fonts (Familjen Grotesk + Source Sans 3, OFL,
                    bundled in data/fonts with licences; never a CDN), page_title (masthead),
                    card_header, stat_tile (eyebrow + numeral + edge-*), empty_state. Pages use
                    Quasar colour names / these classes, never hex. Light is the default.
  config.py         load_config() → Config(visual_mapper, supported_visual_types (derived:
                    standard_visuals + special_visuals), data_types, extract_types,
                    function_names). extract_type(visual_type): standard | button | skip.
  json_report.py    write_json() → <name>.json (SCHEMA_VERSION 2): reports [{name, file, pages}],
                    report (pages with report/title, bookmarks and filters with report), model
                    (incl. live stats), dependencies, unused, quality, lineage {nodes, edges} (ids
                    report:/page:/visual:/table:/column:/measure:/source:, edge types contains
                    (report→page, page→visual, table→field)/uses/filters/depends_on/
                    relationship/loads_from). Every page gets a node (also empty ones), labelled
                    with its own title. Visual/Slicer items have "title" when the visual has one
                    (Documentation.visual_titles from extractors.visual_title(): vcObjects /
                    visualContainerObjects title.text, "fx: T[F]" when bound); lineage labels use
                    it ("Card: Revenue YTD") instead of the field names.
                    Model tables and partitions: connector + source_objects (the labels, as
                    before) and source_locations (2.2.0, spec source-locations SL-3): a list of
                    SourceLocation.to_dict() {connector, server, database, schema, item, path},
                    null where unknown; a partition's own, a table's = its partitions',
                    deduplicated in order. SCHEMA_VERSION is still 2 (keys only added; every
                    existing key and value unchanged).
                    2.3.0 (keys only, still version 2; for Ratatosk's model page): top-level
                    "quality_rules" (Documentation.bpa_rules = bpa.rule_count: how many rules
                    ran, checked or not) and "quality_not_checked" ([{rule_id, rule, category,
                    severity, reason}] from bpa_not_checked; a custom rule: its id as rule,
                    category/severity null) - both null when the BPA did not run - and each
                    model role's "members" (as the model names them).
  lineage_html.py   write_lineage_html(path, documentation_to_dict(...)) → <name>_lineage.html:
                    one self-contained offline page (vanilla JS + SVG, data embedded as JSON with
                    no "<" at all; _render() inserts the data and the escaped title last, in one
                    pass). Edges re-oriented to flow data → report (source → table → column →
                    measure → visual → page → report); relationships left out. Layer per node
                    (measures by dependency depth). build_viewer_data() adds dax_formatted
                    (dax_format.format_dax, measures and calculated columns, only when it
                    differs; details "Expression" stays as written).
                    Views: starts on an overview (sources → tables → pages, or → reports when
                    several; flowOverview: tables in one band per source "<source> · <n> tables",
                    a table with several sources under the first by name, "No source" last; a
                    source's edge goes once to its band header; tables feeding nothing dashed).
                    Double-click / Enter opens an item's lineage (upstream + downstream, or one
                    of them via the drop-down). Toolbar: back/forward (Alt+←/→), "Up a level"
                    (column/measure → table, visual → page, page → report, else overview),
                    Overview, zoom −/Fit/+, "⊟ Collapse groups" (while any is expanded),
                    "Panels" (hides the side panels), "? Guide" (never opens by itself: a "New
                    here?" <button> beside it until it was opened once, localStorage
                    pbixtractor.lineage.guideSeen, every access in try/catch). #<node id> in
                    the URL opens that item (replaceState keeps it in sync; a malformed hash
                    opens the overview); a later hashchange marks an item of the drawn view
                    (jump), else opens it.
                    Big lineages: groupLineage() - per layer, a kind (column/measure/visual)
                    with > GROUP_THRESHOLD (40) items becomes one group node per table
                    (visuals: page; several models: per model too); > 40 such groups → one
                    group for the layer ("53 tables · 190 measures") that expands into the
                    per-table ones; never the selected item; groups of one show the member.
                    Group ids come from what they group ("group:table|<type>|<layer>|<model>|
                    <table>", "group:layer|<type>|<layer>|<model>"), so a mark survives
                    expanding / collapsing. Group nodes (groupNodes, N(id) = item or group)
                    are stacked boxes with a "+"; edges drawn once per pair (tooltip "<n>
                    links"). Click = mark + details (count, "Expand", members); double-click /
                    Enter / "+" = expand() (key in view.expanded, part of the history entry),
                    re-laid out, the members framed. jump(id) (list, details, #<id>) expands
                    the item's group(s), marks it and reveal()s it.
                    Layout: layout(ids, up, down, bands) = barycenter ordering (banded and
                    source layers keep their order); a layer (or a band inside its frame)
                    taller than wrapLimit() (the free area's height at TEXT_MIN_SCALE) wraps
                    into side-by-side columns (wrapColumns: order kept, about equally tall),
                    WRAP_GAP 30 apart (< GAP_X 90), each as wide as its widest box; returns
                    xy, box, bands and how the layers wrap (columns / columnsAt(limit)).
                    Labels (nodeText, cached as n.sized): boxes NODE_MIN_W 210..NODE_MAX_W
                    320 wide; a longer name wraps to 2 lines (wrapLabel), then "…"; the
                    sub-line (type · table) one line, cut to the box; <title> = full name +
                    where. LABEL_FONT 19 / SUB_FONT 18; widths from CHAR_W (Source Sans 3
                    advance widths per ASCII character) - no canvas or DOM text measurement.
                    fmt() formats counts with a regex (no toLocaleString).
                    Graph area: size() is computed at startup from innerWidth/innerHeight, the
                    panel widths (290 + 360; narrow 260; ≤ 700 px the list sits above, 55 vh)
                    and the Panels state - never measured before the first drawing; measure()
                    reads the svg and the toolbar (+ status) height (topH) once the page is
                    shown (rAF + setTimeout; a view not yet moved by the reader is framed again
                    if they differ from the estimate - estimatedTop() simulates the toolbar's
                    flex wrapping from TOOL_W and the status text), after a resize (debounced
                    150 ms) and after the Panels toggle; never per frame. A resize lays the
                    view out again only when the layers would wrap differently or the page
                    crossed the narrow width; otherwise pan and zoom stay and only the markers
                    are recounted. inner() = the free area: below topH, inside a margin strip
                    EDGE 32 px wide along the edges (and left of the narrow details overlay);
                    the graph is clipped to it (<clipPath id="frame">, updateFrame()), the
                    strip still takes clicks, drags and the wheel.
                    Fit: the whole view when it fits at zoom ≥ TEXT_MIN_SCALE 0.5, else the
                    selected item + its direct neighbours (graph.near; groups count as one);
                    when even those need less: TEXT_MIN_SCALE, vertically centred on the item;
                    never above FIT_MAX 0.75; a big overview → fromLeft() at TEXT_MIN_SCALE.
                    Fit, fromLeft, reveal, keepClear and the markers use inner() and the
                    layout's coordinates only (no getBBox).
                    Off-screen markers (#offscreen, contain: strict, class "on"): "12 more ←"
                    per edge in the strip (left/right ones vertical), counted from graph.xy and
                    the pan/zoom (hiddenBySide), updated once per animation frame and only once
                    the wheel stops; a click pans (same zoom) until the nearest hidden item, with
                    its own width/height, is inside the free area (panToward).
                    Speed: node text hidden below zoom 0.5 (svg class small-text) and while the
                    wheel zooms (class zooming, back 150 ms after the last wheel event); nodes
                    drawn as one escaped markup string (esc) with one delegated handler set on
                    #nodes (mouseenter/-leave while capturing); mark/highlight change only the
                    previous and the new item (graph.nodes / .edges / .near per drawing), the
                    rest dims through #viewport.has-hi / .has-mark; the details body is
                    absolute + contain: strict (new details never relayout the graph).
                    Left list: search debounced 150 ms over n.hay in LIST_ORDER (sorted once);
                    type chips + "Unused" in one row of small toggles; rows built 100 at a time
                    ("Show more" + IntersectionObserver, disconnected when the rows are wiped);
                    one delegated handler set; no rebuild on plain navigation (listKey, the
                    #listHead updated before that early return). With a lineage open it shows
                    "In this view (N)" (the drawn items and groups, the shown item first, then
                    in flow order; a group row's ▸ or a search lists its members) with a
                    "Whole model" ("All models") switch, kept in memory; overviews list the
                    whole model without a head. List rows and detail links: click = jump
                    (mark); the browser's dblclick opens the item the first click marked
                    (clickedId, no timer; clicks with detail ≥ 2 do nothing, so a triple-click
                    opens once); Enter opens, Space marks.
                    Details: "Built from" / "Used by: 42 columns · 512 measures" (byType →
                    sections(): a <details> per type, > SECTION_OPEN 10 items start collapsed,
                    links sorted and built on first open, 100 at a time - lazyLinks; its
                    IntersectionObserver disconnected when the details are wiped); groups use
                    the same sections (a layer group: per table/page). DAX in a <pre> that does
                    not wrap (white-space: pre, scrolls sideways): dax_formatted by default,
                    "Show as written" / "Show formatted" (#daxToggle, sessionStorage
                    pbixtractor.lineage.daxAsWritten, all items).
                    Narrow pages (< NARROW_W 1200 px, e.g. the web UI's iframe): the details are
                    a fixed overlay (min(DETAILS_W 320, 100vw - 40)) with a handle
                    (#detailsToggle) collapsing it to a TAB_W 26 px tab; it starts collapsed,
                    opens by itself on a mark / opened item until the handle was used, Escape
                    collapses it; areaW() = graph width - covered() (#offscreen and #toolbar
                    get right = covered); a marked item under it is revealed (keepClear).
                    Several models (the catalog's lineage.html): build_multi_viewer_data([(entry,
                    build_viewer_data)]) → ids "<key>|<id>"; same-named sources merged
                    ("source|<name lower, no brackets>", shared = count, details Models); model
                    nodes "model|<key>" (group "File" or the source label, link = its own lineage
                    page) + model_edges (source → model → report, only for overviews, never in the
                    lineage walk); one global layering (deepest measure chain decides
                    visual/page/report columns). Compact shape: models = [{key, name}] and each
                    node's mi = an index into it (merged sources: none); unused only when true;
                    edges / model_edges = [source index, target index, type] into nodes; same =
                    one group per measure / column / table found in several models
                    (compare.compare_entries): {kind, nodes [indices], versions [compare's
                    version per node; equal = identical (DAX whitespace/case ignored); ranked
                    over all members in the catalog, so the drawn ones need not include 1],
                    apart [[version, other version, what differs]]}. lineage.json per catalog
                    entry stays build_viewer_data's shape (older ones without dax_formatted
                    render). The template unpacks it once on load (n.m / n.model, edges by id,
                    DATA.differs = ids of groups with > 1 version, sameAs(id) → [[other id,
                    identical?, what differs]]). Everything above applies in MULTI mode too.
                    MULTI mode (DATA.multi): start view = shared sources → models → reports;
                    {kind:"model"} = that model's sources → tables → pages/reports (double-click
                    a model); {kind:"all"} = "☰ Show everything" (explicit, owner: never by
                    default); Up a level: table/report → model → start; details show "Same
                    measure in other models" (= / ≠ DAX) and "Open its own lineage viewer"; model
                    filter for the left list; RLS banner names the models only.
  documentation.py  Analysis stage, no file output: build_documentation() → Documentation
                    (report_info, filter_strings, pages: {page: [PageItem]}, model, objects
                    [OBJECT_COLUMNS], relations, unused_columns/measures, exact deps, BPA,
                    live stats, page_info, bookmarks (incl. used_by buttons and filters: BookmarkFilter
                    with changed True/False vs the saved report state, None when the page/
                    visual is gone; empty when Data is not captured), interactivity
                    {(page, visual id): notes}; depends_on(table, name)). Needs the
                    ReportDefinition (ReportExtractor.report) for page/bookmark details.
                    Also parse_tsv_object_name,
                    button_target_and_label, field_description.
  dax.py            find_functions/find_measures/find_columns, text_dependencies() (only
                    used when the dax_parser analysis crashed: exact deps None), highlight_dax()
                    → rich-text segments: tokens re-spaced one space each, except a line's
                    leading spaces, kept as one segment (the formatter's 4-space indent, D28).
  dax_parser.py     tokenize(dax) → [Token(kind, text, position)], lossless ("".join(texts) ==
                    input; the formatter relies on it), never raises: whitespace, comment (//,
                    --, /* */; unclosed → end), string ("" escape), quoted_name ('' escape),
                    bracket_name (]] escape), number, identifier (dotted function names such as
                    PERCENTILE.INC are one token), operator, punctuation, unknown; Token.name
                    unquotes. model_dependencies(model) → Dependency rows (defined here) like
                    TE's DependsOn: sources measures (+ dynamic format string), calculated
                    columns, calculated tables, RLS TablePermission (name = role), calculation
                    items; case-insensitive: T[X] → column, else measure of T (unknown T:
                    nothing); [X] in TE's order (D23, FormulaFixup.cs; _ModelIndex.unqualified):
                    a column of the expression's own table (measures, calc columns, RLS, calc
                    items), else a measure of that table, else a measure in any table (first in
                    model order), else nothing; a calculated table has no own table (measures
                    only); bare table name (not before "(" or "[") →
                    Table, unless a VAR of that name is in scope (to the end of its RETURN
                    block); "RETURN [X]" is no qualified ref. Comments/strings never count.
                    Targets once per source; drop_redundant_table_refs applied.
  dax_format.py     format_dax(dax) → daxformatter.com "long line" style, offline (D3/D12 of
                    the python-analysis spec; close, not byte-identical): tokenize → tree (atoms,
                    calls, ( ) / { } groups, VAR blocks, comments with line-break-before/after
                    flags; comments on the "(" / "," / "=" / RETURN line stay there) → layout:
                    "SUM ( x )", "F ( )", spaces around binary operators (none after a unary
                    sign), a call inline when it fits LINE_LENGTH (120) at its column AND has ≤1
                    nested function call (groups/{ } do not count), else one argument per line
                    (INDENT 4) and ")" on its own line; VAR value on the VAR line when it renders
                    on one line, else on the next one deeper; RETURN alone, its expression one
                    deeper; functions (identifier before "(") and KEYWORDS upper case; names,
                    strings, numbers, comments as written. Unparseable (unbalanced brackets,
                    unclosed string/name/comment, unknown character, VAR without RETURN) or a
                    changed _signature() (tokens without whitespace, function/keyword case
                    ignored) → the input unchanged, logged at DEBUG only. Idempotent. Used by
                    write_documentation_tsv(), the Common sheets' Definition cells and the
                    lineage viewer: lineage_html.build_viewer_data() stores it as
                    dax_formatted (only where it differs), so the viewer and the catalog's
                    lineage across models (lineage.json) show formatted DAX, with "Show as
                    written". The documentation JSON, the catalog comparison (compare.py),
                    dependencies and text matching keep the DAX as written.
  excel_report.py   create_formats(), write_main_workbook(), write_data_workbook(); shared
                    helpers per sheet type (_write_relations, _write_objects, _write_page_sheet,
                    _write_pages_sheet, _write_dependencies_sheet). _Workbook/_Worksheet: text
                    over Excel's 32,767-character cell limit ends in TRUNCATED_MARKER and logs a
                    warning (xlsxwriter cuts plain text silently and drops a too-long rich
                    string altogether). WORKBOOK_OPTIONS: no strings_to_formulas/_urls.
                    Main workbook only, when the BPA ran: Common sheets get "Model quality"
                    after OBJECT_COLUMNS (QUALITY_INDEX; OBJECT_COLUMNS itself does not grow,
                    the data workbook's "common" is unchanged); _write_objects(quality=).
                    _write_objects: the Definition cell of a Measure / Calculated Column
                    (FORMATTED_TYPES) shows format_dax() output (its 4-space indents as they are:
                    highlight_dax keeps leading spaces; no tabs since D28) in both workbooks;
                    Depends On / text matching use the original Definition.
  relationship_graph.py save_relationship_graph() → PNG (networkx spring layout).
  m_sources.py      m_sources(M, queries, name) → (connector, source objects): Schema/Item,
                    Name (single-db connectors), Lakehouse Id/ItemKind, native SQL
                    (Value.NativeQuery / [Query=...] / DirectQuery "query" partitions) via
                    sqlglot tsql (sql_tables(), CTEs dropped), references to other queries
                    followed (shared expressions + single-M-partition tables; parameter
                    queries skipped), "Entered data". Partition.source_summary() uses it;
                    parse_model() sets Partition.queries.
                    source_locations(M, queries=None, name="") (2.2.0, spec source-locations
                    SL-1/SL-2; m_sources() and source_summary() give what they gave before) →
                    [SourceLocation] deduplicated in the order found. SourceLocation = frozen
                    dataclass (connector, server, database, schema, item, path), every part but
                    connector None when unknown, to_dict(). Server + database: the connector
                    call's arguments, each a text literal, else a reference (bare or #"...") to
                    a query (parameter / shared expression) whose whole value is a text literal,
                    with or without meta [...] (one level: _text_value), else None. Connectors
                    (_SERVER_DATABASE_CONNECTORS / _SERVER_CONNECTORS): Sql.Database and
                    PostgreSQL.Database(server, database) → both; Oracle.Database(server,
                    [options]) → the server only; Sql.Databases(server) → the server, its
                    database = the first {[Name="..."]} step (Kind "Database" or none) applied
                    to that call's step, not the first Name anywhere; Fabric.Warehouse → neither
                    (its steps navigate by workspace / warehouse id). Step rule (_Locator): the
                    let steps are parsed (_Query) and each navigation step (Schema/Item, Name,
                    the database Name step, Lakehouse Id) and native query (Value.NativeQuery's
                    first argument; a [Query=...] option → its own call) belongs to the
                    connection of the step or query it is applied to (x = a{[...]} → step a;
                    ref{[...]} → query ref's result; inline Sql.Database(...){[...]}), followed
                    through plain references (a name or call with only {...} / [...] accessors,
                    e.g. db = Source{[Name="lh"]}[Data]); past an object's step the chain is a
                    table, so a Name lookup on it (Config{[Name="x"]}) is no object. When the
                    step cannot be told (Table.Buffer(a){...}): the one connection of the query
                    and its references, else server and database None (connector: the one they
                    share, else "M"). Each query is parsed once per call (memo), so a query
                    reached along two paths (Table.Combine({B, C}), both on src) gives both its
                    connection. Object: Schema/Item → schema + item; a non-container Name step on
                    a Name connector → item; native SQL (sql_locations()): "schema.table" →
                    schema + item, "db.schema.table" → its own database too, "table" → item;
                    temporary tables #t / ##t and table variables @t → none (source_locations
                    and sql_locations only; sql_tables() and m_sources() keep them). Files and
                    web sources (Excel.Workbook / Csv.Document / Json.Document over File.Contents
                    or Web.Contents, SharePoint.*, a bare Web.Contents) → path, resolved like a
                    server; Web.Contents(url, [RelativePath=...]) → url and relative path joined
                    by one "/" when both are text (or text parameters), else None (also options
                    that are not a record literal). Comments: // and /* */ are blanked out
                    (_without_comments, same length) before the call scanner (_connector_calls),
                    the argument splitter (_call_arguments, also m_sources' Value.NativeQuery)
                    and the step parser; strings keep "https://...". Nothing dropped: files and
                    objects first, then every connection no object was placed on, with what is
                    known, even when other sources of the query are located; only a reader of
                    another step's binary (Excel.Workbook([Content])) is listed just when nothing
                    else is (its binary's source is). Never guessed: entered data and calculated
                    tables give none; Lakehouse.Contents gives its item id, no server.
                    Partition.source_locations() uses it.
  azure_auth.py     Shared sign-in + REST. msal / msal_extensions (azure-identity brings them;
                    `[ui]` lists them) are imported only inside functions (_sign_in_module:
                    a `ModuleNotFoundError` of SIGN_IN_MODULES (msal / msal_extensions) →
                    ApiError "The browser sign-in needs <name>: <UI_EXTRA_INSTALL>", the git
                    URL at v<__version__>, imported from the package; any other import error
                    propagates with its traceback), so ApiError, RestClient, the scopes and
                    AUTH_DIR work without them.
                    Accounts (no Azure CLI): MSAL PublicClientApplication
                    (client id 04b07795-..., one app per tenant authority, one shared token
                    cache) - add_account(tenant, timeout, on_warning) = browser sign-in for
                    FABRIC_SCOPE with the account picker (LOGIN_TIMEOUT 180 s), then an ARM
                    token SILENTLY (acquire_token_silent_with_error; a tenant blocking Azure
                    management never opens the browser for it) and the user's tenants from ARM
                    GET /tenants (_list_tenants: _OPENER directly, not RestClient - one attempt
                    per page, TENANTS_PAGE_TIMEOUT 15 s, TENANTS_DEADLINE 30 s for all pages,
                    no 429/5xx retries or Retry-After waits; nextLink followed only over https
                    to management.azure.com) → one Account(username, home_account_id, tenant_id,
                    tenant_name, home; key, label "<user> · <tenant>") per tenant; a listing
                    replaces the user's entries; a failed listing (or ARM token) keeps them and
                    adds/updates only the signed-in tenant, logs a warning and calls
                    on_warning(text); `tenant` or the home tenant becomes active (ensure_account
                    / a credential signing in at a guest tenant with no account: the home
                    tenant, from home_account_id, is added even when unlisted, and made active).
                    _login_lock (RLock) is held for the whole add, around every
                    acquire_token_interactive (one sign-in at a time) and while a user's tokens
                    are deleted. sign_in_in_progress() = a counter (_sign_in_running(); nested
                    and parallel ones counted, ended on every exit path) over the whole
                    add_account / ensure_account (browser, tenant listing, writing the entries)
                    and every interactive sign-in a credential's get_token starts (run threads
                    too). Anything failing after the browser sign-in of an add (the store
                    re-read, _write_store) first deletes the new user's tokens unless that user
                    has an entry (_drop_new_tokens → _delete_unlisted_tokens, as a refused
                    other user's; a failure to delete = a warning), then the error propagates.
                    ensure_account() = the active entry, else one add_account, re-checked
                    under _login_lock (a caller waiting there gets the first caller's account).
                    account_snapshot(wait=True) = (entries, active) from ONE read of
                    accounts.json (wait=False: one attempt, no sleeping - the web UI's poll);
                    accounts() (by user, home first, tenant name), active_account(), writers and
                    _bound_account() all use it. Missing file = no entries; a file that exists
                    but cannot be read (OSError: retried _READ_ATTEMPTS times over ~0.5 s; the
                    replace in _write_store retries PermissionError - both via _retried()) or
                    is damaged (bad JSON/UTF-8, not an object, "accounts" present but not a
                    list, or a non-empty list without one valid entry - D45: "delete it and
                    sign in again"; null / [] = no accounts, invalid entries among valid ones
                    are skipped) →
                    ApiError, never "no accounts": writers read under _store_lock and write
                    nothing, add_account fails before the browser opens, a credential's
                    get_token raises instead of signing in (`account list` → "ERROR: ..."
                    exit 1). accounts_changed_since(stamp) →
                    (changed, stamp) from os.stat only (mtime_ns, size, inode; a missing file
                    has its own stamp; stat error → (True, None)) for cheap polls.
                    use_account(key), find_account(text, exact)
                    (number / key / user / tenant name / tenant id / label; part of one unless
                    exact), remove_account(key): active removed → same user's home tenant, that
                    user's other entry, else the first remaining (_next_active); the user's last
                    entry deletes their ACCOUNT / REFRESH / ACCESS / ID token records straight
                    from the persisted TokenCache (search + remove_*, no MSAL app, so offline),
                    under _login_lock and only if the user still has no entry then
                    (_delete_unlisted_tokens, under _store_lock: a sign-in adding them meanwhile
                    keeps its fresh tokens); if that fails: ApiError "Removed X, but could not
                    delete the tokens ..." after the entry is gone.
                    Files in AUTH_DIR (~/.pbixtractor): accounts.json
                    (entries + active key, no secrets; re-read on every call, so all tabs and
                    the CLI share one active entry) and msal_token_cache.bin (msal_extensions:
                    OS-encrypted when possible, else a 0600 plain file; token_cache_encrypted()).
                    default_credential(tenant): EnvironmentCredential when
                    service_principal_configured() (new one per call); else bound to the entry
                    active when called (tenant = the active user in that tenant); get_token:
                    silent first, browser (login hint) only when MSAL asks for interaction; a
                    sign-in that comes back as another user → ApiError, that user's tokens
                    deleted first unless they have an entry; no
                    active entry → the first get_token signs in (at `tenant` if given) via
                    _ensure_account, the HOME tenant becomes active, the credential uses that
                    user in `tenant`. get_credential(tenant) = default_credential (looked up
                    when called: a replaced one is used), but one service principal credential
                    per process (re-made when any AZURE_* value changes). allow_browser_login(False) (embedded) → ApiError naming the
                    service principal variables. One login serves Fabric, DevOps and Power BI.
                    RestClient(api, scope, credential | pat) .request(method, url, body, raw):
                    _resolve_credential() = the given credential, else get_credential() looked
                    up at call time (once per client; sub-clients reuse it);
                    https only (except localhost), retries 429/5xx/network errors (MAX_ATTEMPTS
                    5, Retry-After seconds or date, max 120 s), no Authorization header on a
                    redirect to another host, a 203/HTML answer = "sign-in page" error.
                    error_text() reads Fabric and Power BI error bodies. ApiError, FABRIC_SCOPE /
                    POWERBI_SCOPE / DEVOPS_SCOPE; default_credential() lives here.
  devops.py         Azure DevOps git: DevOpsClient(org) (PAT from AZURE_DEVOPS_PAT if set):
                    projects, repositories (defaultBranch), branches, files, find_reports
                    (*.Report/definition.pbir), commits(path) for the version picker,
                    download_folder (items $format=zip). fetch_report() downloads only the
                    .Report folder + the model folder its pbir byPath points to, keeping repo
                    paths under output/_devops/<project>/<repo>/<version>; byConnection reports
                    → fetch_report(connected_model=hook) gets the published model (CLI/web pass a
                    hook calling fabric.fetch_connected_model; model mode matches other reports
                    by the same model id); without a hook → error pointing to Fabric.
                    fetch_model_reports(client, project, repo, model, report_paths, dest, version)
                    for batch.py (model = repo path or "service:<id>" via connected_model; failed
                    reports → skipped); model_of_report(pbir, path) → (model path, published id);
                    _write_source() = <report>.devops_source.json (catalog identity), shared with
                    fetch_report. parse_devops_url(url, report=False) = a repository URL (?path=
                    optional: a folder). parse_devops_url() takes browser URLs
                    (?path=...&version=GB|GT|GC...; also the short /org/_git/Repo form). Works
                    for encrypted-label reports (git holds plain PBIP). Safety: only
                    dev.azure.com / *.visualstudio.com over https (more hosts:
                    PBIXTRACTOR_DEVOPS_HOSTS=a,b); repo paths via safe_repo_path() and
                    _resolve_repo_path() (no "..", ":" or "\"; a pbir byPath may not leave the
                    repo); zips checked for containment and MAX_ARCHIVE_BYTES (2 GB unpacked);
                    a non-zip answer (usually a sign-in page) → ApiError.
  service_stats.py  Statistics for a model in the Power BI service via FabricClient.execute_query
                    (Power BI executeQueries, POWERBI_SCOPE). That API accepts plain DAX ONLY -
                    INFO functions and DMVs are rejected (HTTP 400, Microsoft docs; confirmed on
                    the owner's tenant) - so: row counts (one COUNTROWS UNION query, DirectQuery
                    tables and calc groups skipped) + distinct values (COLUMNSTATISTICS()). No
                    sizes / measure types (LiveStatistics.has_sizes False → writers leave size
                    columns empty); those would need the XMLA endpoint, which is NOT planned (a
                    report may live in a Pro workspace). Pipeline uses it when
                    options.service_model is set or <report>.fabric_source.json lies next to the
                    report; it then replaces the .pbix statistics. DirectQuery tables are
                    found with SemanticModel.partition_mode() (partition "default" → the
                    model's defaultMode).
  Report level      Every page/bookmark knows its report (PageDefinition.report/.title,
                    BookmarkDefinition.report, ReportDefinition.reports {name: file}, set by
                    ReportExtractor.extract(report_name=)); filter rows get the report as an 8th
                    column via report_extractor.with_report() (an "All Pages" filter has no page
                    to tell; identical filters of two reports stay two rows). PageInfo/
                    BookmarkInfo.report, Documentation.reports; Excel "report pages",
                    "bookmarks", "report filters" sheets start with a Report column. The page
                    KEY stays the (prefixed) display name, so nothing keyed on pages changed.
                    Prepares running several models / a whole workspace (not built yet).
  Model mode        ExtractionOptions.extra_reports: report_extractor.extract_reports() prefixes
                    page/bookmark display names "<report> › " (before extraction, so button
                    targets match) and page/bookmark ids "<n>:" (after), merges into one
                    ReportDefinition → one Documentation; "unused" = unused by all reports.
                    Fabric: fetch_report(all_reports, all_workspaces) finds reports by datasetId
                    (Power BI REST groups/{ws}/reports); DevOps: every definition.pbir whose byPath
                    resolves to the same model folder. Undownloadable reports → FetchedReport.skipped
                    (warned: "unused" may be incomplete). CLI --all-reports / --all-workspaces /
                    --also; UI switch "All reports on its semantic model". Output named after the
                    model (pipeline.model_name()).
  compare.py        The same item in several models: compare_entries(catalog entries) →
                    {measure|column|table|visual: [groups]}; same = measure by name, column by
                    table[column], table by name, visual by type + title (untitled not compared;
                    a title one report uses for different fields is generic → left out), in ≥2
                    models (visuals ≥2 reports). Compared: measure DAX (whitespace/case ignored)
                    + format; column data type, kind, expression; table sources, storage mode,
                    column set (note: columns only some have); visual fields. Group: name,
                    members [{entry, id, where, version, values}], differs (value names),
                    versions (1 = most common). differences(a, b) = pairwise. Used by
                    catalog.rebuild_catalog (DATA.compare) and lineage multi (same/differs).
  batch.py          Many models in one go (catalog step 2). plan_files(reports, models, chosen,
                    make_client) groups report files by model: its own (.pbix) / <name>.bim /
                    PBIP; one given .bim (or `chosen`) = all reports on it; live-connected →
                    grouped by published model id, downloaded when it runs. plan_fabric(client,
                    workspaces, all_workspaces) lists reports (Power BI API: datasetId,
                    datasetWorkspaceId) and the chosen workspaces' models → one BatchJob per
                    model with all its reports in the searched workspaces; skipped with a reason:
                    paginated reports, models without a report, models in workspaces you cannot
                    open, unlistable workspaces. run_batch(jobs, BatchSettings(output_root,
                    catalog_dir, ..., credential), progress, on_log, on_outcome, should_stop)
                    (BatchSettings.credential → each run's ExtractionOptions.credential, the
                    service statistics; the jobs' downloads keep their own clients): per model
                    job.prepare() (downloads) + run_extraction into <root>/<name> (one report: its
                    name; several: the model's; duplicates "(<workspace>)" / "(2)"), always added
                    to the catalog; a failure never stops the rest; should_stop between models.
                    summary() = "3 of 4 models documented (1 with warnings), 1 failed, 2 skipped".
                    plan_devops(client, project, repo, version, version_type, folder) = one job
                    per model folder (definition.pbir byPath) or published model id (byConnection,
                    downloaded from Fabric) with all its reports; reads every report's pbir (one
                    call each); skipped: unreadable pbir, no model named, model folder missing,
                    model folders (definition.pbism / .pbidataset) without a report. Downloads to
                    <root>/_devops/<project>/<repo>/<version>. select(jobs, patterns) for --only.
  catalog.py        Catalog folder (options.catalog_dir / --catalog / UI "Add to catalog"):
                    entries/<key>.json = one SLIM entry per semantic model (reports+pages, each
                    page's visuals as items [{id, type, label, fields}], tables/columns/measures
                    with DAX, usage field→pages, DAX depends_on, unused flags; no
                    BPA/bookmarks/partitions), models/<key>/ = copied lineage viewer + workbook
                    (relative links, deep links #measure:T[M]) + lineage.json (its
                    build_viewer_data), catalog.json + one offline catalog.html (search names/DAX,
                    visuals by label/fields, filters, details, "Loaded by" across models, "Used by
                    visuals"; home: "Measures in several models" → compare view #compare|<name>
                    (DAX versions, most common first, pages/visuals per model), "Sources loaded by
                    several models"; DATA.compare → "≠ differs" badges in results, "Differences
                    only" filter, a notice on measure/column/table/visual pages ("≠ Not the same in
                    N other models: <model> (DAX)" / "= The same in N"), start page "Differences
                    across models" per kind, compare view #compare|<kind>|<index> = "the same
                    everywhere" values + each version's differing values) + lineage.html
                    (rebuild_lineage → lineage_html.render_multi_lineage_html over the entries
                    with lineage.json; removed when none; linked from catalog.html's header, the
                    web UI rail / buttons "Lineage across models", served at /catalog/lineage.html).
                    add_to_catalog(rebuild=False) leaves the pages for later: batch.run_batch
                    rebuilds once after its last model (ExtractionOptions.catalog_rebuild).
                    Entries added before visuals/lineage.json existed show neither until re-added.
                    Key from origin (source_identity): fabric-<model id> | devops-<proj>-<repo>-
                    <hash> | file-<name>-<hash>; same model again replaces the entry (latest only).
                    CLI `catalog add|list|remove|rebuild FOLDER`. Web UI serves it at /catalog/
                    (default folder output/_catalog). All writes/removals go through _inside()
                    (a crafted key cannot leave the catalog folder); the page only links
                    models/... (safeLink) and embeds JSON with "<" as <. Reports that
                    could not be downloaded are listed per entry ("not_included").
                    Known gap: source names are not database-qualified (Name navigation gives
                    "vw_x", Schema/Item "dbo.vw_x") - cross-model source matching needs server/db
                    (with 6b). Since 2.2.0 the documentation JSON's source_locations carries the
                    server and database of each source (m_sources.source_locations), but the
                    catalog's matching (entries, shared sources, compare.py, the lineage viewer)
                    still uses the labels (connector + source_objects); using the locations
                    there is not built (spec source-locations SL-4).
  web_sources.py    Web UI panels FabricPanel (workspace → report; or scope "Whole workspaces":
                    multi-select + "Also find their reports in my other workspaces") and
                    DevOpsPanel (org → project → repo → branch → report → version/commit; or scope
                    "Whole repository" at the branch's latest, optional folder). Whole scopes:
                    PlanPicker ("List models" → plan() in a thread with progress → a ui.table with
                    checkboxes, NOTHING ticked at first (owner: only what is chosen is
                    documented), filter + "Select all" (of the filtered rows) / "Select none",
                    "Cannot be documented (N)" expansion with the reasons; cleared when the scope
                    inputs change); is_batch, selected_jobs(); markers <fabric|devops>_plan_*.
                    ready(), blocking
                    fetch(progress) → (report folder, model folder). make_fabric_client /
                    make_devops_client are the test seams. Choices remembered in
                    app.storage.general (.nicegui/, gitignored).
                    Account (stand-alone; panels take accounts=AccountState, embedded None):
                    AccountState = one tab's view of the active azure_auth entry (one
                    account_snapshot() per re-read; an ApiError there - accounts.json
                    unreadable or damaged - keeps the tab's last state: no switch, no clearing,
                    logged once per process per distinct message (module-level
                    _logged_read_error under a lock, reset by a good read in any tab), and
                    the poll backs off: doubling from ACCOUNT_POLL_SECONDS up to
                    ACCOUNT_POLL_MAX_SECONDS 60 s, back to normal after a good read), shared
                    by an
                    AccountControl at the top of each panel (above "Sign in / load"): "Signed
                    in as <label>" / "Not signed
                    in", searchable select of the entries (choosing = use_account; ValueError →
                    warning, ApiError/OSError → negative "Could not switch the account: ...";
                    either way the select and status go back to the active entry; each option
                    has its own remove icon: Quasar option slot, the click emits the select's
                    "remove_entry" event with {index, label} via $root.$refs['r<id>'], checked
                    against the options; remove_account without choosing it first - the active
                    one → switch behaviour, another → the lists stay; ApiError → judged after
                    re-reading the list: the entry gone (tokens not deleted) → warning, not
                    "Removed"; still listed or the list unreadable (nothing removed) →
                    negative), an optional "Tenant (id or domain)" input + "Add account"
                    (add_account(tenant, on_warning=...) in run.io_bound; the listing warning,
                    collected in the thread, → warning notify; the input is cleared after a
                    sign-in; ApiError, also an unreadable list → negative notify); the
                    unencrypted-tokens note when entries exist and token_cache_encrypted() is
                    False (asked once, in a thread). A service principal → "Using the service
                    principal from the environment", no choices, and accounts.json is neither
                    read nor followed (no timers at all, no switch listeners, no clearing);
                    AZURE_DEVOPS_PAT → the DevOps panel says the token is used and ignores the
                    account. "Sign in / load" with no active entry calls
                    azure_auth.ensure_account() first (ensure_signed_in; tabs asking at once
                    share one sign-in; otherwise _sync(force=False): re-read only when the
                    file changed); during a run (busy()) or a sign-in it does not re-read the
                    list (a switch made elsewhere is never applied mid-run). "Sign in / load"
                    then uses the panel's client (bound to its account when it was made); a
                    panel without one binds to the entry active in accounts.json, which the tab
                    shows after the run (D37/D46; none + a run → "Wait for the run to
                    finish").
                    sign_in_pending() = azure_auth.sign_in_in_progress() (the whole add/ensure
                    and every browser sign-in a token needs, also a run's); the tab adds its
                    own sign-in from the click on (_own_sign_ins; AccountState.pending() =
                    both, also used by web_ui's run button):
                    every tab polls it (BUSY_POLL_SECONDS) and then shows "Waiting for sign-in
                    in your browser…" with the select / tenant / Add disabled
                    (switch/add/remove refused) and tells on_sign_in listeners (the run
                    button); when it ends the tab re-reads the accounts at once. A change of the
                    active entry (here, another tab or `pbixtractor account`: every
                    ACCOUNT_POLL_SECONDS, 3 s, accounts_changed_since() looks at the file and
                    account_snapshot(wait=False) reads it only if it changed - or anyway when
                    the last full read is ACCOUNT_FULL_READ_SECONDS, 30 s, old, catching a
                    replaced file whose stamp did not change; the poll runs on the event loop
                    and never sleeps; user actions keep the retrying read) calls each panel's
                    _account_switched → the shared _drop_old_account(panel, clear, reload):
                    client dropped, generation +1 (answers on their way are dropped; DevOps
                    _selection() includes it, PlanPicker has its own), the panel's
                    _clear_lists (lists/model-mode switches) and model list cleared, then the
                    workspaces / projects reloaded if they had been loaded (not when no entry
                    is left). busy() (polled every 0.5 s) disables the control with "Wait for
                    the run to finish" (switch/add/remove are also refused then); a switch made
                    elsewhere is applied after the run. Markers <fabric|devops>_account[_status|
                    _tenant|_add|_hint|_note] (tests trigger "remove_entry" on <panel>_account).
  fabric.py         Fabric REST (stdlib urllib): FabricClient (workspaces/reports/
                    semanticModels lists, getDefinition as long-running operation with
                    polling), fetch_report() → <report>.Report + <model>.SemanticModel (TMDL)
                    (model part via download_semantic_model()); fetch_connected_model(client,
                    model_id, workspace?, root) = find_semantic_model() (named workspace first, else
                    every workspace you can open) + download into <root>/<workspace>/
                    + fabric_source.json; definition.pbir rewritten to byPath. Model found via
                    semanticmodelid in the pbir connection string (other workspace by name).
                    Sign-in via azure_auth.get_credential(); FabricClient.powerbi (Power BI REST
                    sub-client) gets the client's own credential (_resolve_credential()), so
                    both APIs use one account even when Power BI is called first.
                    getDefinition needs Contributor (read+write) on the item. reports_on_model(not_searched=...) records
                    workspaces it could not search (→ FetchedReport.skipped).
                    fetch_model_reports(client, model_ws, model, [(ws, report)], dest) for
                    batch.py: the model once + the given reports (each bound byPath, with its
                    fabric_source.json; failures → skipped; all failed → FabricError); shares
                    _fetch_bound_report() with fetch_report's all_reports loop.
  pbix_model.py     The model inside a .pbix (no .bim or other program needed): PBIXRay (MIT dep)
                    unpacks DataModel → metadata.sqlitedb (TOM tables) → database_from_metadata()
                    builds the TMSL dict (TOM enum codes → TMSL names; skips internal H$/R$/U$
                    tables (SystemFlags bit 1 - bit 2 marks calculated tables such as DATATABLE
                    or field parameters, which are kept) and rowNumber columns; carries annotations, so BPA ignore rules survive, and
                    isAvailableInMdx; perspectives with their tables/columns/measures/hierarchies
                    (Perspective* TOM tables; without a PerspectiveTable table the model gets the
                    annotation PERSPECTIVE_OBJECTS_UNKNOWN and the BPA leaves
                    PERSPECTIVES_WITH_NO_OBJECTS "not checked"), alternateOf (AlternateOf) and
                    defaultPowerBIDataSourceVersion (0/1/3 → powerBI_V1/V2/V3, from memory of the
                    TOM enum; other values left out) when the metadata has them).
                    compatibilityLevel 1567, or 1601 when a measure has a dynamic format string:
                    this matters for loading the generated .bim in Tabular Editor (the comparison
                    tool, tools/compare_tabular_editor.py) - TE 2.29 refuses a property newer than
                    the level ("Unrecognized JSON property: formatStringDefinition") - not for the
                    pipeline's BPA, which is Python. Verified on a real .pbix vs its exported .bim: only the known
                    version differences; TE BPA 125 = 125 findings. statistics_from_metadata():
                    rows (row-number column), distinct values ONLY for hash dictionaries
                    (DictionaryStorage.Type 1; value encoding stores a range), sizes via PBIXRay.
                    The pipeline writes <name>_model.bim (a download; never <name>.bim)
                    and uses the .pbix statistics when the service gives none.
                    has_embedded_model() (zip listing only), live_connection() (Connections file
                    → model id, workspace name if the connection string has it).
  semantic_model.py model_source(path) → the .bim file or TMDL definition folder (accepts
                    .SemanticModel folders and model.tmdl too; Tabular Editor (the developer
                    check) loads both). read_model(path) → SemanticModel
                    (tables, columns,
                    measures, hierarchies+levels, partitions incl. Direct Lake entity, relationships
                    with cardinality/direction/active, shared expressions, roles/RLS).
                    Partition.source_summary() → (connector, source objects) labels and
                    Partition.source_locations() (2.2.0) → [SourceLocation]: an M partition =
                    m_sources.source_locations(expression, queries, table); a Direct Lake entity
                    = connector "Direct Lake" with its schema + item, no server or database
                    (Direct Lake is out of scope); a legacy "query" partition =
                    m_sources.sql_locations(SQL, "SQL query") (no server); calculated tables and
                    policy ranges = none.
                    For the BPA also: annotations (dict) on model/tables/columns/measures/
                    hierarchies/partitions/relationships/roles/expressions, Column
                    is_available_in_mdx / alternate_of, Level/Partition/Role description,
                    Partition.data_source, Role.members, Table.calculation_group (an empty
                    group too) + is_calculated, SemanticModel model_name, data_sources
                    (DataSource name/type), perspective_tables, default_powerbi_datasource_version,
                    variation_columns (variation defaultColumn targets). tmdl.py fills the same
                    (annotation nodes, alternateOf, variation, member, perspectiveTable,
                    dataSource); pbix_model.py fills them from the .pbix metadata too.
                    model_to_dataset() → DataFrame identical to TE's TSV (verified on a real model:
                    all 459 objects match; only DAX whitespace differs; levels follow each
                    hierarchy - the workbooks read that order). write_documentation_tsv(model,
                    path) → documentation.tsv exactly like TE2 ExportProperties + SaveFile (header
                    Object+properties, \n-joined, no trailing newline, \n/\r/tab escaped, empty
                    cells, no quoting, UTF-8 no BOM; documentation_tsv_rows() = TE's order: all
                    hierarchies, then all levels); the Expression of measures and calculated
                    columns goes through dax_format.format_dax() (imported in the function:
                    dax_format → dax_parser imports semantic_model), the rest as in the model. structurally_used_columns():
                    relationship keys, sort-by and hierarchy-level columns. Hierarchy levels are
                    sorted by `ordinal` (the .bim array order is not the level order).
  tmdl.py           TMDL folder → TMSL dict (same shape as a .bim) → parse_model(), so
                    both formats share one reader. parse_tmdl(): indentation tree (tabs),
                    `key: value` properties (".." with "" escapes), bare flags = true,
                    `///` descriptions, `= expr` inline / multi-line (two tabs deeper than
                    the object) / ``` fenced, `ref table X` at top level of model.tmdl =
                    table order. Verified against Tabular Editor 2.29 -TMDL exports of AW
                    (0 differences) and a real model: only calculated columns with an inferred
                    type lack dataType in TMDL (DataType "Unknown"). Test fixture:
                    tests/sample_tmdl.py (TE export of the sample BIM).
  tabular_editor.py Developer-only: used by tools/compare_tabular_editor.py and its tests (and the
                    `tabular_editor` tests), not by the program. Re-exports the names that moved
                    out (BpaViolation/SEVERITIES/DEFAULT_BPA_RULES → bpa.py, Dependency/
                    drop_redundant_table_refs → dax_parser.py, LiveStatistics/ColumnStatistics/
                    statistics_from_rows → statistics.py), so old imports work.
                    find_tabular_editor() (+ Input/TabularEditorLocations.txt,
                    add_tabular_editor_location()); run_script() (write C# script with %FOLDER%, run
                    TE2 -S, collect output files); run_best_practice_analyzer() runs TE's
                    Analyzer in a script → (violations, rule errors) with rules from
                    data/BPARules.json (Microsoft, MIT, see BPARules.LICENSE). Do NOT use the
                    "-A" console output: it is truncated unpredictably (112 of 125 findings).
                    export_dependencies() runs a C# script (DependsOn) →
                    Dependency rows (measures, calc columns/tables, RLS TablePermission);
                    export_documentation_tsv() = the old TabularScript.cs TSV export.
  statistics.py     LiveStatistics (tables, table_rows, table_sizes, columns, measure_types,
                    errors; has_sizes, model_size), ColumnStatistics (distinct values,
                    dictionary/data/hierarchy size), statistics_from_rows() (INFO.*-shaped rows
                    → statistics, aggregated like VertiPaq Analyzer: dictionary + data + H$
                    hierarchy per column), used by service_stats.py; pbix_model.py fills
                    LiveStatistics itself. (live_model.py, the Desktop detection, was removed
                    2026-10-30.)
  model_sheets.py   add_model_sheets() (model tables/columns/roles/parameters, optional live
                    stats columns; bpa= adds a last "Model quality" column to tables/columns -
                    main workbook only) and add_bpa_sheets() (model quality summary + findings).
                    bpa_by_object(violations) → {key: cell text} ("<severity>: <rule>" per line,
                    High/Medium/Low/other, then rule name), bpa_cell(cells, table, name=None);
                    matched case-insensitively by ObjectType (Measure, *Column → 'Table'[Name];
                    *Table → name; others ignored) via parse_bpa_object_name() ('' and ]] escapes).
                    add_bpa_sheets(not_checked=[(rule ID, reason)], a plain list; excel_report
                    passes Documentation.bpa_not_checked): after the rule
                    table on "model quality summary" (both workbooks) a "Rules not checked"
                    block lists each rule not checked (severity, category, name, "Not checked",
                    reason; not_checked_rows()), so "missing" never reads as "passed".
  bpa.py            Python Best Practice Analyzer (D16: the only BPA a run uses). run_bpa(model,
                    statistics=None, rules_path=DEFAULT_BPA_RULES, custom=None, disabled=(),
                    dependencies=None) (D29: the pipeline computes model_dependencies once per
                    run and passes it here; None = computed when a rule needs it)
                    (custom = bpa_custom CustomRules, checked after the built-ins by
                    rule_findings(); disabled = built-in ids skipped: neither findings nor
                    "not checked"; a raising custom rule → not_checked "error: ..." + warning)
                    → (violations [BpaViolation
                    (defined here, with SEVERITIES and DEFAULT_BPA_RULES), most severe first], not_checked [(rule ID, reason)]).
                    rule_count(model, rules_path, custom, disabled) = how many rules run_bpa runs
                    with those arguments (built-ins not switched off, not in the model's ignore
                    annotation, not above its compatibility level - the shared _left_out() -
                    plus every custom rule); the JSON's quality_rules (2.3.0).
                    Rule metadata from data/BPARules.json (load_rules / rule_by_id, BpaRule);
                    each check is a hand port of the rule's Expression (quoted in a comment),
                    registered by rule ID in CHECKS via @check(id, requires=..., reason=...).
                    Objects per TE scope (iter_objects → BpaObject), named as TE does (D24,
                    GetTypeName / DaxObjectFullName): Model ("Model"), "Table (<mode>)" /
                    "Calculated Table" / "Calculation Group Table" ('Table', ' doubled; mode by
                    table_mode(): an entity partition → "DQ over AS", else the partitions' mode
                    (defaultMode for "default"), all equal → that mode, mixed → "Hybrid"), every
                    column "Column" ('Table'[Name], ] as ]]), Measure ([Name], ] as ]]),
                    Hierarchy ('Table'[Name], ] NOT escaped), Level, partitions
                    (partition_type_name: "Partition (M - <mode>)", "(Legacy - <mode>)", "(DQ
                    over AS)", "(Policy Range)"), Calculation Item, Relationship (te_name),
                    Perspective, Role, Table Permission (name = its table), "Data Source (Power
                    Query)" (structured), "Data Source (Legacy)" (provider), "Expression" (shared
                    expression; all three as Tabular Editor's GetTypeName).
                    "Table (DirectQuery)" in a rule = table_mode DirectQuery (a Hybrid table is
                    not). _Context.referenced_by builds its index locally and caches it only
                    when complete (a crash = that rule's "not checked", the next rule retries).
                    D26: the high-cardinality rule skips columns without a distinct count;
                    "needs statistics" only when no column has one. A rule the model's ignore
                    annotation lists is dropped before the statistics check (never "not
                    checked"). All 71 rules have a check. The 21 DAX_RULES: regexes run on the
                    expression text like TE's RegEx.IsMatch (comments and strings included, same
                    (?i) flags; names TE pastes into a regex are re.escape'd); DependsOn /
                    ReferencedBy (and ReferencedBy.AllMeasures, transitive) come from
                    dax_parser.model_dependencies; FullyQualified from
                    dax_parser.reference_occurrences (D23 order; a calculated table has no own
                    table); object-level security is not read
                    (UNNECESSARY_COLUMNS takes it as unset). not_checked reasons:
                    "needs statistics" (row counts/cardinality from LiveStatistics, else
                    Vertipaq_* / LongLengthRowCount / DateTimeWithHourMinSec annotations; RI
                    violations only via annotation), "not supported offline" (a rule without a
                    check, e.g. from another rules file), "error: ..." (a check raised: warning,
                    never a failed run). Rules above the model's compatibility level are skipped
                    silently (as TE). BestPracticeAnalyzer_IgnoreRules annotations ({"RuleIDs":
                    [...]}) on an object or the model (= every object) suppress findings. KPIs
                    are not modelled (their scope is never checked; no "[M].KPI" names).
                    model_sheets.parse_bpa_object_name / bpa_by_object read [M] (matched by
                    measure name) and 'T' / "Table (<mode>)" as well as the older shapes.
  bpa_custom.py     Custom model quality rules (D6, D17, D18): a YAML file defined by
                    PBIxtractor, USER_RULES_PATH = azure_auth.AUTH_DIR / "bpa_rules.yaml" (tests:
                    conftest points it at a temp folder) or --bpa-rules FILE. `version: 1`,
                    `disabled: [built-in ids]`, `rules: [{id ([A-Za-z0-9_-]+, unique, not a
                    built-in's), name, category (default Custom), severity Low|Medium|High,
                    description, scope, conditions (all hold), any (one holds)}]`, condition
                    {property, op, value}. SCOPES: Measure, Column (every column), CalculatedColumn,
                    Table (also calculated / calculation group), Relationship, Model; PROPERTIES
                    name, table, description, format_string, data_type (TE spelling, e.g. Double),
                    display_folder, hidden, expression (measures + calculated columns), dependants
                    (ReferencedBy count from model_dependencies), each with the scopes it exists on
                    (another scope = validation error); OPS equals / not_equals / contains / in
                    (a list) case-insensitive, matches = a `regex`-package search, case-sensitive
                    unless the pattern has (?i) (D25, as .NET Regex.IsMatch; compiled once,
                    lru_cache), timeout MATCH_TIMEOUT = 2.0 s per object (D32): a TimeoutError =
                    no match, breaks() logs one WARNING per rule and run ("Custom model quality
                    rule <id>: the pattern took longer than 2 s on <object>; skipped", kept in
                    _Context.custom_timeouts) and the run goes on; validate_rule compiles with
                    `regex` too; is_empty / not_empty (no value); hidden/dependants compare
                    values. load_rule_file(path) →
                    RuleFile(rules, disabled, errors "<id | rule #n | file X>: <problem>"), never
                    raises for content: bad YAML → no rules; a bad rule is dropped; unknown
                    disabled ids named. validate_rule(dict), rule_from_dict / rule_to_dict,
                    save_rule_file(path, rules, disabled) (temp file + os.replace, key order as
                    above), evaluate_rule(rule, model, statistics=None) (for the web UI's
                    "Test"; ignore annotations apply). Findings use iter_objects' names/types.
  readers.py        read_report(path): .pbix (legacy Report/Layout or PBIR Report/definition/),
                    .pbip, or <name>.Report folder → ReportDefinition → PageDefinition →
                    VisualDefinition (fields as FieldBinding(role, expr, query_ref,
                    display_name), aliases, objects, container_objects, filters, sync_group,
                    hidden). PageDefinition: hidden, page_type (Tooltip/Drillthrough, only
                    from string names), interactions (VisualInteraction source/target/kind).
                    ReportDefinition.bookmark_details: BookmarkDefinition (captures data/
                    display/page, target_visuals, hidden_visuals, group, filters:
                    CapturedFilter(level All Pages|This Page|Visual|Slicer, page, visual, raw
                    filter-pane entry) from explorationState filters.byExpr (entries with a
                    condition) and slicer selections objects.merge.general[].properties.filter;
                    slicer_selection() reads the same spot of a visual). All format-specific
                    JSON knowledge lives here; zip files are read on demand.
  extractors.py     Helpers: clean_literal, get_aliases/resolve_field (resolve fields via the
                    query's From aliases), iter_field_refs, ReportContext (page + bookmark
                    id → display name). BaseExtractor / VisualExtractor / FilterExtractor
                    (one condition describer for report/page/visual filters) / PageExtractor.
                    Emit ExtractedItem / ExtractedFilter (models.py) → .to_list() rows.
  models.py         ExtractedItem, ExtractedFilter (pydantic row models).
  visual_helpers.py VisualTypeMapper: visual type → (item_type, display name) from YAML.
  data/data.yaml    data_types (projection role → label), function_names (DAX highlight
                    list), visual_type_metadata (standard_visuals, special_visuals,
                    button_types), extract_types (visual type → standard/button/skip).
  constants.py      DEFAULT_COLORS (DAX highlight colours), DESCRIPT_TAG, REPORT_COLUMNS.
  logger.py         setup_logger()/get_logger() (console handler); capture_logs(callback)
                    context manager (per run, used by the pipeline) + CallbackHandler; captures
                    only the calling thread's records (parallel tabs keep their logs apart).
  utils/__init__.py write_to_excel (rich strings), is_excel_open_with_file (tries to open the
                    file for writing), excel_sheet_name, safe_name (file names from service
                    names; also avoids CON/NUL/...; fabric.safe_name = devops.safe_name = it).
```

### Data flow
1. `ReportExtractor.extract()` → `read_report()` normalises the report, builds
   `ReportContext`, extracts report filters, then per page → `PageExtractor.extract(page, ctx)`.
   Format differences handled in readers.py:
   | | Legacy (`Report/Layout`, UTF-16 LE, nested JSON strings) | PBIR (UTF-8, one file each) |
   |---|---|---|
   | pages | `sections[]` | `definition/pages/<p>/page.json`, order in `pages.json` |
   | fields | `singleVisual.prototypeQuery.Select` (+ `From` aliases), roles via `projections` queryRef, renames in `columnProperties` | `visual.query.queryState.<role>.projections[].field` (Entity refs), `displayName`/`nativeQueryRef` |
   | formatting / actions | `singleVisual.objects` / `vcObjects` | `visual.objects` / `visualContainerObjects` |
   | groups | `config.singleVisualGroup` | `visualGroup` |
   | filters | `filters` (string), field in `expression` | `filterConfig.filters`, field in `field` |
   | bookmarks | `config.bookmarks` (groups via `children`) | `definition/bookmarks/*.bookmark.json` + `bookmarks.json` |
   | report filters | top-level `filters` | `report.json` `filterConfig` |
   | hidden page | section `config.visibility == 1` | page.json `visibility: HiddenInViewMode` |
   | edit interactions | section `config.relationships` (type 1 Filter, 2 Highlight, 3 None) | page.json `visualInteractions` (DataFilter/HighlightFilter/NoFilter) |
   | slicer sync | `singleVisual.syncGroup.groupName` | `visual.syncGroup.groupName` |
   | hidden visual | `singleVisual.display.mode == hidden`, group `singleVisualGroup.isHidden` | visual.json `isHidden` |
   | bookmark capture | `options.suppressData/suppressDisplay/suppressActiveSection`, `targetVisualNames`; hidden visuals in `explorationState.sections.*.visualContainers.*.singleVisual.display` / `visualContainerGroups.*.isHidden` | same structure in `*.bookmark.json` |
   PBIR buttons/groups/bookmarks are so far only tested with the hand-built fixture
   (`tests/sample_pbir.py`), not a real report.
2. Item rows: `[Page, Visual Type, Visual ID, Table, Name, Display Name, Type]`
   (`REPORT_COLUMNS`). Type is the projection role label, `"Hierarchy"`, `"Formatting"`
   (field used only in formatting objects), or for buttons the action type.
   Buttons (and shapes/images with an action): Visual Type `actionButton`, Name = target
   display name (or `(missing bookmark: <id>)` / `(missing page: <id>)` when deleted —
   `documentation.is_missing_target()`; counted as PageInfo.broken_buttons, JSON item
   `"broken": true`, "⚠" in the viewer label), Display Name = button label.
   Groups: Visual Type `Group`, Visual ID = group name, Display Name = group display name.
   Filter rows: `[page, item_name, filter_type, table, field, operator, value]`,
   filter_type `"Visual"`, `"This Page"` or `"All Pages"` (report level; used for
   unused-detection only, not shown in the workbooks yet). Compound conditions have an
   empty operator and the full text in value (e.g. `"> 2019 and < 2030"`).
   Layout structures: button action in `singleVisual.vcObjects.visualLink[].properties`
   (`type`, `bookmark`, `navigationSection`); bookmarks in `config.bookmarks` (groups via
   `children`); fields in `singleVisual.prototypeQuery.Select` with roles in `projections`.
   Hierarchy levels: the layout only has the level name (queryRef is unreliable: sometimes
   column, sometimes level). documentation.resolve_hierarchy_columns() maps level → column
   from the model (level "Year" → column "Year Number").
3. `run_extraction()` always reads the model with `read_model(model_path)`. The measures/columns
   dataset comes from `model_to_dataset(model)` (and is written as `documentation.tsv`; columns: Object, Name, Description, SourceColumn, Expression,
   FormatString, DataType, DisplayFolder; Object names `Model.T.<Table>`, `.C.<Col>`, `.M.`,
   `.H.`, `.P.`, `Relationship.<guid>`). Relationships (sheet columns Type, Child, Direction,
   Parent, Child Column, Parent Column, Cardinality, Active) and the table list always come
   from the model. Unused detection first drops `structurally_used_columns()`, then (with
   exact dependencies, from dax_parser.model_dependencies() on every run) everything any DAX
   references by (table, name); only if that analysis crashes it falls back to DAX text
   matching of measures and calculated columns (misses unqualified refs, matches text in
   comments). Measures stay "unused" unless a visual, filter or other DAX
   uses them — listed separately as "Measures not used in this report".
4. Writes `<name>.xlsx` (Common + one tab per report page, also empty pages + Pages + model
   sheets) and
   `<name>_data.xlsx` (pages, common, relationships, unused measures [Type column],
   dependencies [MeasureName, Dependent, Object Type, Dependent Type], model tables,
   model columns, model roles/parameters if any, model quality summary, model quality).
   Statistics (.pbix / service) fill Rows/Size/% columns (the service has no sizes) and the
   .pbix metadata the measure DataType; otherwise they stay empty.
   Both workbooks also get "report pages", "bookmarks" (if any) and "report filters"
   sheets; the Interactivity column holds hidden state, sync group and changed interactions.
   Workbooks are created with strings_to_formulas=False (conditions like "= Grey" used to
   become broken formulas).
   Common sheets (OBJECT_COLUMNS) list measures and calculated columns (Type "Calculated
   Column" = a column with DAX; data columns are only on "model columns") in model order,
   with "Depends On" (what the object references; was "Dependants" before 2026-09-29).
   When the BPA ran (bpa_violations not None), `<name>.xlsx`'s Common, model tables and model
   columns sheets end with a "Model quality" column: the rules each object breaks, one per line
   (`High: [Performance] ...`), empty when none; no column at all when the BPA did not run.
   `<name>_data.xlsx` never gets it (its model quality sheets hold the findings).

## Known bugs / gotchas (open as of 2026-09-29)
- Never trust the Select `Name`/queryRef string for table/field — it goes stale when
  measures are renamed or moved (e.g. `_Measures.Total Sales Budget` is really
  `SalesBudgets[Total Sales Budget OC]`). Always use `resolve_field()`. The queryRef is
  only for matching projection roles / columnProperties and hierarchy columns.
- Tooltip/drillthrough page detection is untested on real files (no sample uses them);
  legacy numeric pageBinding types are ignored on purpose.
- Bookmark filter state (2026-09-30): only the owner's two reports were checked; none of their
  data-capturing bookmarks changes a filter (the "changed" path is unit-tested only). Not read:
  cross-highlight selections (`visualContainers.*.highlight`) and drill state. With "Selected
  visuals", page/report filters are still listed (assumed applied - not verified in Desktop).
- Old `Input/*.csv` files (from the removed DearPyGUI "User Input" tab) are not read; only
  `Input/TabularEditorLocations.txt` is, and only by the developer check
  (tabular_editor.find_tabular_editor()).
- Text-matching dependency fallback order is set-based (not stable across runs). The data
  workbook's "dependencies" sheet headers (MeasureName, Dependent, ...) are unchanged on purpose
  (possible downstream consumers).
- Nothing in a run is Windows-only (Tabular Editor and Desktop detection are gone); only the
  Tabular Editor developer check needs Windows or Wine.
- Editing tip: shell heredocs/sed mangle backslash escapes (\t, \n, \x00) in Python/C# code —
  write patch scripts with the file tool instead. Line endings: .gitattributes `text=auto`
  (LF in the repo, CRLF in the Windows checkout).

## Direction (agreed with owner, 2026-09-29)
- Must support **both** report formats: classic `.pbix` (`Report/Layout`) and PBIP/PBIR
  (`definition/pages/*/visuals/*/visual.json`), plus PBIR-Legacy `report.json`.
  Both readers produce the same typed report model.
- Must be able to read reports/models **remotely** (Fabric workspace / Azure DevOps git),
  via the Fabric REST `getDefinition` API and the DevOps git API (built), not only local files.
- Source databases are mostly **Azure SQL DB / Fabric (Warehouse, Lakehouse SQL endpoint)**
  → prefer Entra-token auth (`azure-identity`) + `mssql-python`/`pyodbc`; Postgres is secondary.
- Committed tests use one hand-built, anonymised sample report written in three formats
  (`tests/sample_layout.py` legacy, `tests/sample_pbir.py` PBIR .pbix + PBIP folder); every
  extraction test runs on all three and must give identical rows. Real reports are only used
  locally via `PBIXTRACTOR_SAMPLE_PBIX`.
- Plan order: Step 0 (fix regressions, done) → 1 typed model + local readers (done for
  reports: readers.py; models: semantic_model.py (.bim) + tmdl.py (TMDL, done 2026-09-29)) →
  model extras (done 2026-09-29: unused measures, model sheets, BPA, exact dependencies,
  live statistics) → 2 modular handlers/writers (run_cmd split into documentation.py /
  excel_report.py / dax.py / relationship_graph.py, config.py + extract_types handler
  registry, JSON writer done) → 3 report details (done 2026-09-29: page visibility/type,
  interactions, sync groups, hidden visuals, bookmarks sheet, report filters sheet) →
  4 HTML lineage viewer (done 2026-09-29; Excel cannot show it inline) → 5 pipeline + CLI +
  NiceGUI web UI with the viewer embedded (done 2026-09-29; DearPyGUI removed) →
  1b DevOps/Fabric readers → 6 SQL/Fabric source lineage (sqlglot).

## Status and open items (2026-10-06)
Done: both report formats, .bim + TMDL, CLI + web UI, 1b Fabric + Azure DevOps fetch (UI pickers
and CLI; Fabric download verified on a real workspace), model mode (all reports on one model), service
statistics (plain DAX after the tenant rejected INFO functions with HTTP 400; the plain-DAX
version is tested with fakes only, not yet re-run on the tenant), catalog
step 1, 6a (native SQL via sqlglot; Name-navigation / query-reference / entered data verified on
three real reports). A full audit (security, extraction correctness, remote/pipeline/UI,
hygiene) was fixed on 2026-09-30; see git history for details.
Done 2026-10-01..06 (owner-tested on local files, Fabric and DevOps): report as a level above
pages (several reports per run); the model read from inside a .pbix (no .bim needed); published
models fetched from Fabric for live-connected .pbix and DevOps byConnection reports; RLS
indicators (web UI, lineage viewer, catalog); drop-zone-first upload UI; lineage list click =
mark, double-click = open.
Account switching (2026-10-27): built - `pbixtractor account` and the web UI account control;
automated tests only, real-tenant checks pending.

Versioning: **2.0.0** is the v2 line (`ft_v2`, with the viewer work of `feat/viewer-improvements`)
merged into `main` and tagged `v2.0.0` by the owner (decided 2026-10-06, released 2026-12). Earlier
tags: only `v2.0.0b1`; `v0.3.0` never existed, so the data-platform pin below must move to a real
tag. pyproject.toml and `__init__.__version__` both carry the version (keep them equal).
**2.1.0** is the core/UI split (spec core-split): a plain `pbixtractor` is the library,
`pbixtractor[ui]` the app (the web UI; the browser sign-in and accounts work in both, since
azure-identity brings msal); the licence field is the SPDX `license = "MIT"`. Not on PyPI:
install from `git+https://github.com/MackanT/PBIxtractor@v<version>` (README, UI_EXTRA_INSTALL).
**2.2.0** is the source locations (spec source-locations): m_sources.source_locations /
Partition.source_locations and `source_locations` (server, database, schema, item, path) on
each table and partition of the documentation JSON; SCHEMA_VERSION stays 2 (keys only added),
and the workbooks, documentation.tsv, the lineage viewer and the catalog are unchanged. The
version is in pyproject.toml, `__init__.__version__` and uv.lock's own entry; the README's
install lines pin the current version.
**2.3.0** adds the rules not checked, the number of rules run and each role's members to the
documentation JSON (keys only, SCHEMA_VERSION stays 2; json_report above), for Ratatosk's model
page (its milestone 3b-2, decision Q184). bpa.rule_count() counts what run_bpa() runs, through
the same _left_out() test; pipeline._best_practice_analyzer() returns it as a third value. The
README's install lines pin `@v2.3.0`.

Open, by owner priority:
- **Catalog step 2 (owner, 2026-10-06), built 2026-10-06** (batch.py; automated tests only so
  far - real-workspace checks in MANUAL_TESTS.md): whole Fabric workspaces, a whole Azure DevOps
  repository (or folder) and multi-model drops/file lists → one documentation per model, all in
  one catalog; workspaces/repositories list the models first and only the ticked ones run (CLI:
  --list / --only). Follow-ups: removing catalog entries of models that no longer exist; a tag
  or older commit for "Whole repository" in the UI (the CLI's --ref already does it).
- **Across models (owner, 2026-10-06), built 2026-10-06**: the catalog's lineage.html (models
  first, shared sources, one model at a time, "Show everything" only on request), visuals
  searchable in the catalog, and differences flagged (compare.py): measures, columns, tables and
  titled visuals that exist in several models/reports but are not the same → "≠" notices,
  "Differences only", compare views; lineage nodes marked ≠ with the same notice. Checked in
  Edge on 12 real local models (258 measures / 41 tables differ - many _Measures tables only by
  their dummy columns) and on 8 re-documented local reports (19 of 38 titled visuals differ,
  e.g. a "% BU" card on another budget measure). Next steps (not built): fuzzy matching
  (similar names, nearly identical DAX); maybe ignoring tables without sources (measure tables)
  in the column-set check if it stays noisy; older documentation JSON without report items or
  visual titles: re-document.
- Module + stand-alone (owner, 2026-09-30): PBIxtractor must work stand-alone AND as a module
  inside the owner's private data-platform NiceGUI app (read only via `gh api`; never clone it
  or store its content on this PC). Phase 1 done: theme.py + restyled stand-alone UI.
  Phase 2 done (web_config.py, register/build_page, tests/test_embedding.py, docs/EMBEDDING.md).
  Phase 3 (2026-09-30): PBIxtractor side done - build_page(title=) + no padding when embedded,
  theme sync sent via run_javascript (works in ui.sub_pages hosts), register(access=...) gates
  the file routes (403, fails closed), azure_auth uses EnvironmentCredential when a service
  principal is in the environment (never a browser then), version 0.3.0. data-platform side:
  branch `feat/powerbi-docs` created via the GitHub API (owner opens the PR/merges); it pins
  `pbixtractor @ git+...@v0.3.0`, a tag that never existed: when the owner wires it, it must become
  `pbixtractor[ui] @ git+https://github.com/MackanT/PBIxtractor@v2.1.0` (a plain `pbixtractor`
  has no web UI from 2.1.0 on; an accepted break, nothing is edited there from this repo; see
  Versioning). Earlier plan note: integration in data-platform
  (git dependency pinned to a tag + one nav section) - done there, not from here. Later: restyle
  the generated lineage/catalog HTML pages; logo/about page (logo_large.png kept for it).
- 6b database lineage (lower): connect to Azure SQL / Fabric Warehouse / Lakehouse SQL endpoint
  with an Entra token (`azure-identity` + `mssql-python` or `pyodbc` + ODBC Driver 18), read
  `sys.sql_modules` / `sys.sql_expression_dependencies`, parse with `sqlglot.lineage` → view →
  base table/column edges + a "sources" sheet. Read-only account with VIEW DEFINITION suffices.
  The catalog's source names are not database-qualified yet (needed for cross-model matching);
  the JSON's source_locations (2.2.0) now carries the server and database to match on, but the
  catalog's matching still uses the labels.
- Cross-model impact (catalog) after 6b.
- Excel → lineage viewer links (low). Web UI polish (run history, model tab, JSON search).
- Not planned: XMLA sizes for service models (reports may live in Pro workspaces).

Tests: tests/conftest.py blocks real sign-in (get_credential / default_credential raise,
AZURE_DEVOPS_PAT and the service principal variables AZURE_TENANT_ID, AZURE_CLIENT_ID,
AZURE_CLIENT_SECRET and AZURE_CLIENT_CERTIFICATE_PATH removed, the browser sign-in allowed again
for every test (azure_auth._browser_login_allowed reset), azure_auth.AUTH_DIR in a temp folder,
no OS keyring, azure_auth._new_app and MSAL's acquire_token_interactive raise), allows only local
sockets, and points NiceGUI storage at a temp folder - pass fake clients/credentials
(tests/test_azure_auth.py: a fake MSAL app; an autouse fixture there restores the real
default_credential, which get_credential goes through, and drops a kept service principal
credential). Web UI tests poll (`_wait_for`) instead of fixed sleeps.

Regression runs (`tools/regress.py`, `Input/regression.json`) use live reports: local only
(Input/ and output/ are gitignored) - they are not part of PBIxtractor and never go into the repo
(this PC's list: `CLAUDE.local.md`). Manual checks on real reports: the gitignored
`MANUAL_TESTS.md`.
- `uv` is not on PATH in PowerShell: use `~\.local\bin\uv.exe`. `uv sync` error 396 = the uv cache
  holds cloud placeholders → `uv cache clean <packages from uv.lock>`, then sync again.
- Tabular Editor (developer check only) must be ≥2.29 (2.21 failed the BPA script and TMDL
  loading).
- Many client .pbix files are **Purview-encrypted** (start with `.pfile`): they cannot be read; the run fails with a clear ReportReadError (no traceback).
  Use Fabric or DevOps for those.

## Checking the HTML viewer
No Node.js here, but headless Edge works (run from PowerShell; bash paths fail):
`msedge.exe --headless=new --disable-gpu --user-data-dir=<tmp> --window-size=1600,900
--virtual-time-budget=5000 --screenshot=<png> file:///<html>` — then view the PNG.
The web UI can be shot the same way at `http://127.0.0.1:<port>/` (start it with
`pbixtractor web --no-browser`); a "Connection lost" toast in the shot is headless virtual time,
not a bug. Clicking is not possible there: result views were checked with a scratch script that
calls `web_ui._render_result()` from a root page. Automated UI tests use NiceGUI's
`user_simulation(web_ui.index)` inside `asyncio.run` (tests/test_web_ui.py; no pytest-asyncio).

## Refactoring safety net
Output is deterministic (except the graph PNG layout). Regression check on real reports:
```powershell
# Input/regression.json (gitignored): {"reports": [{"name": "AW", "report": "...pbix", "model": "...bim"}]}
uv run --frozen python tools/regress.py --save-baseline   # before the change -> output/_baseline/
uv run --frozen python tools/regress.py                   # after: compare every workbook
uv run --frozen python tools/compare_xlsx.py OLD.xlsx NEW.xlsx     # one pair, cell by cell
uv run --frozen python tools/compare_models.py Model.bim X.SemanticModel/definition  # .bim vs TMDL
```
compare_xlsx compares sheets, values, rich-text runs and resolved styles (not style indexes).
Intended output changes: show the diff to the owner, then re-save the baseline. Unit tests
(`tests/test_documentation.py::test_workbooks_end_to_end`, `tests/test_pipeline.py`) cover the
pipeline and CLI on the anonymised sample data.

## Conventions
- black/ruff, line length 100, py311 target. Google-style docstrings with Args/Returns.
  `black --check src tests` passes (black 26, the lock's version). The one formatting-only
  commit is listed in `.git-blame-ignore-revs` (GitHub's blame skips it; locally:
  `git config blame.ignoreRevsFile .git-blame-ignore-revs`).
- New config belongs in `data/data.yaml`, not in Python constants.
- Don't commit anything in `output/` or `Input/` (both gitignored; regression config and
  baselines live there and may contain client data).
- `tools/` holds developer scripts (not part of the package): regress.py, compare_xlsx.py,
  compare_models.py, compare_tabular_editor.py (`MODEL [--tabular-editor PATH] [-o OUT.xlsx]`:
  the Python BPA + dax_parser dependencies vs Tabular Editor 2's on one .bim / TMDL / .pbix model;
  prints per-rule and dependency differences, writes compare_tabular_editor.xlsx with sheets
  summary, bpa differences, dependency differences, object types; exit 2 = no TE or model, 1 = TE
  failed. Python side gets no statistics, so statistics rules are "not checked" there),
  compare_quality.py (`OLD_data.xlsx NEW_data.xlsx`: only the "model quality" and "dependencies"
  sheets of two data workbooks - e.g. an old Tabular Editor run vs a new Python run of the same
  model; case/space-insensitive; exit 0 same, 1 different, 2 bad arguments; zipfile, no openpyxl).

## Branches
- `main`: legacy single-file `PB-Ixtractor.py` (has working button/bookmark logic).
- `ft_v2`: src-layout refactor, YAML config, typed readers/extractors; merged into `main` as
  version 2.0.0 (tag `v2.0.0`), together with the viewer work of `feat/viewer-improvements`.
- Remote: https://github.com/MackanT/PBIxtractor
