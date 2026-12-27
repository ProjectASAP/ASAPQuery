#!/usr/bin/env python3
"""Offline checks of the Markdown docs. Run from the repository root.

1. Every relative link (Markdown or `<a href>`) in every tracked *.md file
   resolves to a file or folder in the repository, and a `#anchor` into a
   Markdown file names one of its headings (GitHub's heading slugs). A page
   the docs site publishes (PUBLISHED) links relatively only into published
   folders; anything else in the repository gets an absolute GitHub URL, or
   the link would break on the site.
2. Every flag in `asap_planner`'s usage line
   (crates/core/planner/asap-planner-cli/src/bin/asap_planner.rs) appears in
   the `asap_planner` section of docs/cli-reference/index.md, and that
   section names no flag the usage line lacks. The command is not a clap
   program, so its flags are not generated like the other commands'.
3. A code block in the docs marked `<!-- include: <path> -->` (path from
   the repository root) and closed by `<!-- end include -->` holds exactly
   that file, so a quoted example that CI runs cannot drift from its page.
   The pages in REQUIRED_INCLUDES must have one.
4. Every docs/**.md path named in a source file (code comments, scripts,
   workflows) exists.
5. Every `"wire_version": N` in the docs is INSTALLABLE_PLAN_WIRE_VERSION.
6. Old product names: no tracked file names the Docker image `asap-backend`
   (it is `asapdb`), and docs/ and deployment/ never call the product
   "ASAPQuery-backend" except in a link or reference to that old
   repository (`ProjectASAP/ASAPQuery-backend`, its URL or `#N`).
7. Coding-agent prompts (docs/_includes/prompts/*.txt), which an agent runs as
   written: every `asapdb-cli <subcommand>` they name has a section in
   docs/cli-reference/index.md, every flag given to it (or to
   `asapdb-cli` alone or `asapdb-server`) is in that section, every cargo
   package they name is a workspace package, every repository path they
   name exists, and no cargo command or command that reaches the network
   (curl, wget, pip install, git clone, docker build, ...) is given except
   the whole commands in PROMPT_ALLOWED_COMMANDS. The toolchain and
   default port they state match deployment/Dockerfile, Cargo.toml and the
   CLI reference. In every tracked Markdown file, each flag given to
   scripts/quickstart.sh is in its `--help`. A prompt is not a page of its
   own: a published page quotes it (an include, in the page's coding-agent
   tip), and no Markdown file links to it.

Exits 1 and lists each problem when a check fails.
"""

import collections
import os
import re
import subprocess
import sys

# The folders the docs site publishes.
PUBLISHED = (
    "docs/user-guide/",
    "docs/library-user-guide/",
    "docs/developer-guide/",
    "docs/cli-reference/",
    "docs/api-reference/",
)
# Pages that quote an example CI runs.
REQUIRED_INCLUDES = (
    "docs/library-user-guide/plan-a-workload.md",
    "docs/developer-guide/planner/lower-a-query.md",
    # Their example files are planned by bins/asapdb-cli/tests/user_guide.rs.
    "docs/user-guide/accuracy-and-cost.md",
    "docs/user-guide/workload/supported-queries.md",
    "docs/user-guide/workload/writing-a-workload.md",
)
HREF = re.compile(r"""<a\s[^>]*href=(?:"([^"]+)"|'([^']+)')""")

LINK = re.compile(r"!?\[[^\]]*\]\(\s*<?([^)\s>]+)>?(?:\s+\"[^\"]*\")?\s*\)")
REFERENCE = re.compile(r"^\s*\[(?!\^)[^\]]+\]:\s*(\S+)")
HEADING = re.compile(r"^(#{1,6})\s+(.*?)\s*#*\s*$")
SCHEME = re.compile(r"^[a-zA-Z][a-zA-Z0-9+.-]*:")


def tracked(*patterns):
    out = subprocess.run(
        ["git", "ls-files", "--", *patterns], capture_output=True, text=True, check=True
    )
    return sorted(f for f in out.stdout.split("\n") if f and os.path.isfile(f))


def markdown_files():
    return tracked("*.md")


def published(path):
    return path.startswith(PUBLISHED)


def lines_outside_code(text):
    """(line number, line) for each line outside fenced code blocks, with
    inline code spans blanked."""
    fence = None
    for number, line in enumerate(text.split("\n"), 1):
        stripped = line.lstrip()
        marker = re.match(r"(`{3,}|~{3,})", stripped)
        if marker:
            if fence is None:
                fence = marker.group(1)[0] * len(marker.group(1))
                continue
            if stripped.startswith(fence):
                fence = None
                continue
        if fence is not None:
            continue
        yield number, re.sub(r"`+[^`]*`+", "", line)


def slug(heading):
    """GitHub's anchor for a heading."""
    text = re.sub(r"<[^>]+>", "", heading)
    text = re.sub(r"\[([^\]]*)\]\([^)]*\)", r"\1", text)
    text = text.replace("`", "").strip().lower()
    text = re.sub(r"[^\w\- ]", "", text, flags=re.UNICODE)
    return text.replace(" ", "-")


_anchors = {}


def anchors_of(path):
    if path not in _anchors:
        found = set()
        counts = {}
        with open(path, encoding="utf-8") as f:
            text = f.read()
        fence = None
        for line in text.split("\n"):
            stripped = line.lstrip()
            marker = re.match(r"(`{3,}|~{3,})", stripped)
            if marker:
                fence = None if fence else marker.group(1)
                continue
            if fence:
                continue
            m = HEADING.match(line)
            if m:
                base = slug(m.group(2))
                n = counts.get(base, 0)
                counts[base] = n + 1
                found.add(base if n == 0 else f"{base}-{n}")
            for explicit in re.findall(r"<a\s+(?:name|id)=\"([^\"]+)\"", line):
                found.add(explicit)
        _anchors[path] = found
    return _anchors[path]


def check_links():
    problems = []
    for path in markdown_files():
        with open(path, encoding="utf-8") as f:
            text = f.read()
        for number, line in lines_outside_code(text):
            targets = LINK.findall(line) + [d or s for d, s in HREF.findall(line)]
            ref = REFERENCE.match(line)
            if ref:
                targets.append(ref.group(1))
            for target in targets:
                if SCHEME.match(target) or target.startswith("//"):
                    continue
                file_part, _, anchor = target.partition("#")
                if file_part.startswith("/"):
                    problems.append(f"{path}:{number}: absolute link {target}")
                    continue
                resolved = (
                    os.path.normpath(os.path.join(os.path.dirname(path), file_part))
                    if file_part
                    else path
                )
                if not os.path.exists(resolved):
                    problems.append(f"{path}:{number}: {target} does not exist")
                    continue
                if published(path) and not published(
                    resolved + ("/" if os.path.isdir(resolved) else "")
                ):
                    problems.append(
                        f"{path}:{number}: {target} leaves the published docs; use "
                        f"https://github.com/ProjectASAP/AsapDB/"
                        f"{'tree' if os.path.isdir(resolved) else 'blob'}/main/{resolved}"
                    )
                    continue
                if anchor and resolved.endswith(".md") and os.path.isfile(resolved):
                    if anchor not in anchors_of(resolved):
                        problems.append(
                            f"{path}:{number}: {target}: no heading #{anchor}"
                        )
    return problems


def check_asap_planner_flags():
    source = "crates/core/planner/asap-planner-cli/src/bin/asap_planner.rs"
    reference = "docs/cli-reference/index.md"
    with open(source, encoding="utf-8") as f:
        code = f.read()
    usage = re.search(r'const USAGE: &str = "(.*?)";', code, re.S)
    if not usage:
        return [f"{source}: no USAGE constant"]
    flags = set(re.findall(r"--[a-z][a-z-]*", usage.group(1)))
    with open(reference, encoding="utf-8") as f:
        page = f.read()
    section = re.search(r"^## `asap_planner`\n(.*?)(?=^## |\Z)", page, re.S | re.M)
    if not section:
        return [f"{reference}: no `asap_planner` section"]
    documented = set(re.findall(r"`(--[a-z][a-z-]*)", section.group(1)))
    problems = [
        f"{reference}: asap_planner flag {flag} is not documented"
        for flag in sorted(flags - documented)
    ]
    problems += [
        f"{reference}: asap_planner section names {flag}, which {source}'s USAGE lacks"
        for flag in sorted(documented - flags)
    ]
    return problems


INCLUDE = re.compile(
    r"<!-- include: (\S+) -->\n```[a-z]*\n(.*?)```\n<!-- end include -->", re.S
)


def check_includes():
    problems = []
    for path in markdown_files():
        with open(path, encoding="utf-8") as f:
            text = f.read()
        markers = re.findall(r"^<!-- include:", text, re.M)
        if not markers:
            if path in REQUIRED_INCLUDES:
                problems.append(f"{path}: no <!-- include: ... --> example")
            continue
        found = INCLUDE.findall(text)
        if len(found) != len(markers):
            problems.append(
                f"{path}: an include marker is not followed by one code block and <!-- end include -->"
            )
        for source, quoted in found:
            if not os.path.isfile(source):
                problems.append(f"{path}: included file {source} does not exist")
                continue
            with open(source, encoding="utf-8") as f:
                if f.read() != quoted:
                    problems.append(
                        f"{path}: the code block quoting {source} differs from the file"
                    )
    return problems


# docs/ paths source files may name although they are not in this
# repository, each with why.
DOC_PATHS_ELSEWHERE = {
    # Other repositories' files, named with their repository.
    "docs/api/api_univmon.md": "asap_sketchlib's docs",
    "docs/query-catalog.md": "ProjectASAP/ASAPWorkloads",
    # The planner concepts doc that comments in asap-stage3-plan-selection,
    # asap-cost and asap-types cite was never added to either repository;
    # the comments are listed for a follow-up that writes it or repoints
    # them.
    "docs/design/planner/concepts/memo-groups-properties-requirements.md": "missing (follow-up)",
}
# Source files whose docs/ paths are made-up test inputs, not references.
DOC_PATHS_AS_TEST_INPUTS = (
    "scripts/ci/test_check_docker_context.py",  # paths it matches ignore rules against
    "scripts/ci/test_check_docs.py",  # prompts the prompt check's tests feed it
)

DOC_PATH = re.compile(r"\bdocs/[A-Za-z0-9_./-]+\.md\b")


def check_doc_paths_in_sources():
    problems = []
    for path in tracked(
        "*.rs", "*.py", "*.sh", "*.toml", "*.yml", "*.yaml", "*.js", "*.mjs"
    ):
        if path.startswith("docs/") or path in DOC_PATHS_AS_TEST_INPUTS:
            continue
        with open(path, encoding="utf-8", errors="replace") as f:
            for number, line in enumerate(f, 1):
                for doc in DOC_PATH.findall(line):
                    if not os.path.isfile(doc) and doc not in DOC_PATHS_ELSEWHERE:
                        problems.append(
                            f"{path}:{number}: names {doc}, which does not exist"
                        )
    return problems


def check_wire_version():
    source = "crates/core/planner/asap-types/src/plan/mod.rs"
    with open(source, encoding="utf-8") as f:
        m = re.search(r"INSTALLABLE_PLAN_WIRE_VERSION: u32 = (\d+);", f.read())
    if not m:
        return [f"{source}: no INSTALLABLE_PLAN_WIRE_VERSION"]
    problems = []
    for path in markdown_files():
        if not path.startswith("docs/") or path.startswith("docs/design/"):
            continue
        with open(path, encoding="utf-8") as f:
            for number, line in enumerate(f, 1):
                for found in re.findall(r'"wire_version":\s*(\d+)', line):
                    if found != m.group(1):
                        problems.append(
                            f"{path}:{number}: wire_version {found}, but {source} says {m.group(1)}"
                        )
    return problems


OLD_IMAGE_NAME = re.compile(r"(?<![\w-])asap-backend(?![\w-])", re.I)
# "ASAPQuery-backend" not after `ProjectASAP/` (its GitHub URL or `#N`).
OLD_PRODUCT_NAME = re.compile(r"(?<!ProjectASAP/)(?<![\w-])ASAPQuery-backend(?![\w-])")
# A Markdown link to the old repository may name it in its text.
OLD_REPOSITORY_LINK = re.compile(
    r"\[[^\]]*\]\([^)]*ProjectASAP/ASAPQuery-backend[^)]*\)"
)
OLD_PRODUCT_NAME_FOLDERS = ("docs/", "deployment/")
# This check and its tests spell the old names.
OLD_NAME_CHECKERS = ("scripts/ci/check_docs.py", "scripts/ci/test_check_docs.py")


def old_name_problems(path, text):
    """The old names one file uses, as problems."""
    problems = []
    for number, line in enumerate(text.split("\n"), 1):
        if OLD_IMAGE_NAME.search(line):
            problems.append(
                f"{path}:{number}: names the image asap-backend; it is asapdb"
            )
        if path.startswith(OLD_PRODUCT_NAME_FOLDERS) and OLD_PRODUCT_NAME.search(
            OLD_REPOSITORY_LINK.sub("", line)
        ):
            problems.append(
                f"{path}:{number}: calls the product ASAPQuery-backend; say AsapDB or the data plane "
                "(links to the old repository name it ProjectASAP/ASAPQuery-backend)"
            )
    return problems


def check_old_names():
    problems = []
    for path in tracked():
        if path in OLD_NAME_CHECKERS:
            continue
        try:
            with open(path, encoding="utf-8") as f:
                text = f.read()
        except UnicodeDecodeError:
            continue
        problems += old_name_problems(path, text)
    return problems


PROMPTS = "docs/_includes/prompts/"
CLI_REFERENCE = "docs/cli-reference/index.md"
QUICKSTART = "scripts/quickstart.sh"
# A command a prompt runs, with what follows it up to the end of its code
# span or line: `asapdb-cli <subcommand>`, `asapdb-cli` alone (its own
# flags) or `asapdb-server`, also run by a path (`target/release/asapdb-cli`,
# `./asapdb-server`); not a cargo package (`-p asapdb-cli`).
PROMPT_COMMAND = re.compile(
    r"(?<!-p )(?<!--package )(?<![=\w-])(asapdb-cli(?: [a-z][a-z-]*)?|asapdb-server)\b([^`\n]*)"
)
# A whole flag token, so `--report_json` is not read as `--report`.
PROMPT_FLAG = re.compile(r"(?<![\w-])--[A-Za-z0-9][\w-]*")
# A repository path: a top-level folder of the repository, then a file.
PROMPT_PATH = re.compile(r"(?<![\w./-])((?:docs|scripts|deployment|tools|bins|crates)/[A-Za-z0-9_./-]*[A-Za-z0-9_-])")
PROMPT_CARGO_PACKAGE = re.compile(r"(?:^|\s)(?:-p|--package)(?:\s+|=)([A-Za-z0-9_-]+)")
# Commands that reach the network, and every cargo command (they download
# crates): a prompt gives none of them but PROMPT_ALLOWED_COMMANDS.
# Cargo subcommands, to tell `cargo --locked install` from `cargo --version
# and ...` (a bare `cargo <word>` is a cargo command whatever the word).
CARGO_SUBCOMMANDS = (
    r"(?:add|bench|build|check|clippy|doc|fetch|fmt|generate-lockfile|init|install|login|metadata"
    r"|new|publish|remove|run|search|test|tree|uninstall|update|vendor)\b"
)
PROMPT_NETWORK = re.compile(
    r"(?<![\w.-])(cargo(?=\s+[a-z+]|(?:\s+--?[\w-]+)+\s+" + CARGO_SUBCOMMANDS + r")|curl|wget|pip3? install|pipx|uvx|npm (?:install|i)|npx"
    r"|yarn|gh|ssh|scp|rsync|nc|podman"
    r"|git (?:clone|fetch|pull|push|ls-remote|submodule)"
    r"|docker (?:pull|push|run|login|build|buildx build|compose)|docker-compose"
    r"|apt(?:-get)?|brew|go (?:get|install)|rustup (?:update|install|toolchain|target|component))(?![\w-])"
)
# The whole commands a prompt may give although PROMPT_NETWORK matches
# them, each compared with the command as written up to the end of its
# code span or line, so an appended argument fails.
PROMPT_ALLOWED_COMMANDS = (
    # write-a-workload.txt: the documented build of the command line (it
    # downloads crates, which the prompt says).
    "cargo build --release -p asapdb-cli",
    # install-check.txt: local.
    "curl --version",
    # install-check.txt: the drop-in probe of the user's own Prometheus.
    "curl -fsS --max-time 5 $PROMETHEUS_URL/api/v1/status/buildinfo",
)

# What prompt_problems compares a prompt with.
RepoFacts = collections.namedtuple(
    "RepoFacts", "reference packages quickstart_flags dockerfile cargo_toml exists"
)


def cli_sections(reference):
    """Each `## `<command>`` section of the CLI reference: its flags."""
    sections = {}
    for name, body in re.findall(r"^## `([^`]+)`\n(.*?)(?=^## |\Z)", reference, re.S | re.M):
        sections[name] = set(re.findall(r"`(--[A-Za-z0-9][\w-]*)", body))
    return sections


def workspace_packages():
    """The package names of the tracked Cargo.toml files."""
    names = set()
    for path in tracked("Cargo.toml", "*/Cargo.toml"):
        with open(path, encoding="utf-8") as f:
            package = re.search(r"^\[package\]\n(.*?)(?=^\[|\Z)", f.read(), re.S | re.M)
        if package:
            name = re.search(r'^name\s*=\s*"([^"]+)"', package.group(1), re.M)
            if name:
                names.add(name.group(1))
    return names


def logical_lines(text):
    """(line number, line), a line ending in `\` joined with the next."""
    logical = []
    for number, line in enumerate(text.split("\n"), 1):
        if logical and logical[-1][1].endswith("\\"):
            logical[-1] = (logical[-1][0], logical[-1][1][:-1] + " " + line.strip())
        else:
            logical.append((number, line))
    return logical


def quickstart_flag_problems(path, text, flags):
    """Flags given to scripts/quickstart.sh (up to the end of the code span
    or line) that its `--help` lacks."""
    problems = []
    for number, line in logical_lines(text):
        for rest in re.findall(r"(?<![\w-])" + re.escape(QUICKSTART) + r"([^`\n]*)", line):
            for flag in PROMPT_FLAG.findall(rest):
                if flag not in flags:
                    problems.append(f"{path}:{number}: {QUICKSTART} has no flag {flag} (see its --help)")
    return problems


def prompt_problems(path, text, facts):
    """The commands, flags, packages and paths `text` (the prompt at `path`)
    names that the CLI reference or the repository lacks, the network
    commands it gives, and its wrong claims about the toolchain and port,
    as problems."""
    sections = cli_sections(facts.reference)
    problems = quickstart_flag_problems(path, text, facts.quickstart_flags)
    for number, line in logical_lines(text):
        where = f"{path}:{number}"
        for command, rest in PROMPT_COMMAND.findall(line):
            if command not in sections:
                problems.append(f"{where}: `{command}` has no section in {CLI_REFERENCE}")
                continue
            for flag in PROMPT_FLAG.findall(rest):
                if flag not in sections[command]:
                    problems.append(f"{where}: `{command}` has no flag {flag} in {CLI_REFERENCE}")
        for match in PROMPT_NETWORK.finditer(line):
            command = " ".join(line[match.start():].split("`")[0].split()).rstrip(".,;:")
            if command.startswith("cargo"):
                for package in PROMPT_CARGO_PACKAGE.findall(command):
                    if package not in facts.packages:
                        problems.append(f"{where}: `{command}` names package {package}, which the workspace lacks")
            if command not in PROMPT_ALLOWED_COMMANDS:
                problems.append(
                    f"{where}: `{command}`: {match.group(1)} downloads or reaches the network; "
                    "a prompt gives only the whole commands in PROMPT_ALLOWED_COMMANDS"
                )
        for named in PROMPT_PATH.findall(line):
            if not facts.exists(named):
                problems.append(f"{where}: names {named}, which does not exist")
    rust = re.search(r"builds with Rust (\d+(?:\.\d+)*)", text)
    docker_rust = re.search(r"^FROM rust:(\d+\.\d+)", facts.dockerfile, re.M)
    if rust and (not docker_rust or rust.group(1) != docker_rust.group(1)):
        found = docker_rust.group(1) if docker_rust else "no rust image"
        problems.append(f"{path}: says deployment/Dockerfile builds with Rust {rust.group(1)}; it uses {found}")
    if "no rust-toolchain file" in text and (facts.exists("rust-toolchain") or facts.exists("rust-toolchain.toml")):
        problems.append(f"{path}: says there is no rust-toolchain file, but there is one")
    if "no rust-version" in text and re.search(r"^rust-version\s*=", facts.cargo_toml, re.M):
        problems.append(f"{path}: says Cargo.toml has no rust-version, but it has one")
    stated = re.search(r"its --listen default, (\S+?)\)", text)
    listen = re.search(r"^\| `--listen <LISTEN>` \| `([^`]+)`", facts.reference, re.M)
    if stated and (not listen or stated.group(1) != listen.group(1)):
        problems.append(f"{path}: states --listen's default is {stated.group(1)}; {CLI_REFERENCE} disagrees")
    return problems


def prompt_placement_problems(prompts, pages):
    """Each prompt in `prompts` that no published page in `pages` (path to
    text) quotes, and each link in `pages` to a prompt, as problems."""
    problems = []
    for prompt in prompts:
        marker = f"<!-- include: {prompt} -->"
        if not any(path.startswith(PUBLISHED) and marker in text for path, text in pages.items()):
            problems.append(f"{prompt}: no published page quotes it (<!-- include: {prompt} --> in its tip)")
        name = os.path.basename(prompt)
        for path, text in pages.items():
            for target in LINK.findall(text) + [m[0] or m[1] for m in HREF.findall(text)]:
                if os.path.basename(target.split("#")[0]) == name:
                    problems.append(f"{path}: links to {prompt}; link to the page whose tip quotes it")
    return problems


def check_prompts():
    help_out = subprocess.run(["bash", QUICKSTART, "--help"], capture_output=True, text=True)
    if help_out.returncode != 0:
        return [f"{QUICKSTART} --help failed: {help_out.stderr.strip()}"]
    texts = {}
    for name in (CLI_REFERENCE, "deployment/Dockerfile", "Cargo.toml"):
        with open(name, encoding="utf-8") as f:
            texts[name] = f.read()
    facts = RepoFacts(
        reference=texts[CLI_REFERENCE],
        packages=workspace_packages(),
        quickstart_flags=set(PROMPT_FLAG.findall(help_out.stdout)) | {"-h", "-y"},
        dockerfile=texts["deployment/Dockerfile"],
        cargo_toml=texts["Cargo.toml"],
        exists=os.path.exists,
    )
    prompts = tracked(PROMPTS + "*")
    problems = []
    for path in prompts:
        with open(path, encoding="utf-8") as f:
            problems += prompt_problems(path, f.read(), facts)
    pages = {}
    for path in markdown_files():
        with open(path, encoding="utf-8") as f:
            pages[path] = f.read()
        problems += quickstart_flag_problems(path, pages[path], facts.quickstart_flags)
    return problems + prompt_placement_problems(prompts, pages)


def main():
    problems = (
        check_links()
        + check_asap_planner_flags()
        + check_includes()
        + check_doc_paths_in_sources()
        + check_wire_version()
        + check_old_names()
        + check_prompts()
    )
    for problem in problems:
        print(problem)
    if problems:
        print(f"{len(problems)} problem(s)", file=sys.stderr)
        return 1
    print("docs check passed")
    return 0


if __name__ == "__main__":
    sys.exit(main())
