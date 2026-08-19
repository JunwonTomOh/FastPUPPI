#!/usr/bin/env python3
"""Prepare, submit, and validate one runPerformanceNTuple job per sample."""

from __future__ import annotations

import argparse
import json
import re
import shlex
import shutil
import subprocess
import sys
from collections import Counter
from pathlib import Path
from typing import Any


REPO_ROOT = Path(__file__).resolve().parents[1]
DEFAULT_MANIFEST = REPO_ROOT / "performance_samples.json"
DEFAULT_CFG = REPO_ROOT / "NtupleProducer/python/runPerformanceNTuple.py"
DEFAULT_RUNNER = REPO_ROOT / "scripts/run_performance_job.sh"
DEFAULT_WORK_DIR = REPO_ROOT / "performance_jobs"
STANDARD_SUBMIT_MODULE = "lxbatch/share"
JOB_FIELDS = (
    "job_id",
    "sample_id",
    "input_list",
    "input_count",
    "tuple_output",
    "nano_output",
    "global_tag",
    "max_events",
    "threads",
    "report_every",
)
SAFE_ID = re.compile(r"^[A-Za-z0-9_.-]+$")


class WorkflowError(RuntimeError):
    pass


def positive_int(value: str) -> int:
    parsed = int(value)
    if parsed < 1:
        raise argparse.ArgumentTypeError("value must be at least 1")
    return parsed


def load_manifest(path: Path) -> tuple[dict[str, Any], list[dict[str, Any]]]:
    try:
        data = json.loads(path.read_text())
    except FileNotFoundError as exc:
        raise WorkflowError(f"manifest does not exist: {path}") from exc
    except json.JSONDecodeError as exc:
        raise WorkflowError(f"invalid JSON in {path}: {exc}") from exc

    if data.get("schema_version") != 1:
        raise WorkflowError("manifest schema_version must be 1")
    defaults = data.get("defaults", {})
    samples = data.get("samples")
    if not isinstance(defaults, dict) or not isinstance(samples, list):
        raise WorkflowError("manifest requires object 'defaults' and list 'samples'")

    seen: set[str] = set()
    for index, sample in enumerate(samples):
        if not isinstance(sample, dict):
            raise WorkflowError(f"sample #{index} is not an object")
        missing = {"id", "version", "label", "input_dir"} - sample.keys()
        if missing:
            raise WorkflowError(
                f"sample #{index} is missing: {', '.join(sorted(missing))}"
            )
        sample_id = str(sample["id"])
        if not SAFE_ID.fullmatch(sample_id):
            raise WorkflowError(f"unsafe sample id: {sample_id!r}")
        if sample_id in seen:
            raise WorkflowError(f"duplicate sample id: {sample_id}")
        seen.add(sample_id)

    return defaults, samples


def select_samples(
    samples: list[dict[str, Any]], sample_ids: list[str], select_all: bool
) -> list[dict[str, Any]]:
    by_id = {sample["id"]: sample for sample in samples}
    if select_all:
        selected = [sample for sample in samples if sample.get("enabled", True)]
    else:
        if not sample_ids:
            raise WorkflowError("specify one or more sample ids, or use --all")
        unknown = [sample_id for sample_id in sample_ids if sample_id not in by_id]
        if unknown:
            raise WorkflowError(f"unknown sample id(s): {', '.join(unknown)}")
        selected = [by_id[sample_id] for sample_id in sample_ids]
    if not selected:
        raise WorkflowError("no samples selected")
    return selected


def safe_component(value: str) -> str:
    component = re.sub(r"[^A-Za-z0-9_.-]+", "_", value).strip("._-")
    if not component:
        raise WorkflowError(f"cannot make a safe filename from {value!r}")
    return component


def input_uri(path: Path) -> str:
    text = str(path)
    if text.startswith("/eos/cms/"):
        return f"root://eoscms.cern.ch/{text}"
    return f"file:{text}"


def output_uri(path: Path) -> str:
    """Return the XRootD URI for an EOS output directory."""
    text = str(path.resolve())
    legacy_home = re.fullmatch(r"/eos/home-([a-z])/(.+)", text)
    if legacy_home:
        text = f"/eos/user/{legacy_home.group(1)}/{legacy_home.group(2)}"
    if text.startswith("/eos/user/"):
        return f"root://eosuser.cern.ch/{text}"
    if text.startswith("/eos/cms/"):
        return f"root://eoscms.cern.ch/{text}"
    raise WorkflowError(
        f"cannot infer an XRootD endpoint for {path}; pass --output-uri explicitly"
    )


def discover_root_files(input_dir: str) -> list[str]:
    if input_dir.startswith("root://"):
        raise WorkflowError(
            "remote directory discovery is not supported; use a mounted /eos/cms path"
        )
    directory = Path(input_dir)
    if not directory.is_dir():
        raise WorkflowError(f"input directory does not exist: {directory}")
    files = sorted(path for path in directory.rglob("*.root") if path.is_file())
    if not files:
        raise WorkflowError(f"no ROOT files found under: {directory}")
    return [input_uri(path) for path in files]


def resolved_setting(
    cli_value: Any,
    sample: dict[str, Any],
    defaults: dict[str, Any],
    name: str,
    fallback: Any,
) -> Any:
    if cli_value is not None:
        return cli_value
    return sample.get(name, defaults.get(name, fallback))


def write_jobs(path: Path, rows: list[dict[str, str]]) -> None:
    lines = ["# " + "\t".join(JOB_FIELDS)]
    for row in rows:
        values = [row[field] for field in JOB_FIELDS]
        if any(any(character.isspace() for character in value) for value in values):
            raise WorkflowError(f"job fields cannot contain whitespace: {values}")
        lines.append("\t".join(values))
    path.write_text("\n".join(lines) + "\n")


def write_condor_queue(path: Path, rows: list[dict[str, str]]) -> None:
    lines = []
    for row in rows:
        values = [row[field] for field in JOB_FIELDS]
        if any("," in value or "\n" in value for value in values):
            raise WorkflowError(f"Condor queue fields cannot contain commas: {values}")
        lines.append(",".join(values))
    path.write_text("\n".join(lines) + "\n")


def condor_quote(value: Path | str) -> str:
    return str(value).replace("\\", "\\\\").replace('"', '\\"')


def default_submit_dir(work_dir: Path) -> Path:
    return Path.home() / ".fastpuppi_condor" / safe_component(work_dir.name)


def require_afs(path: Path) -> None:
    if not str(path.resolve()).startswith("/afs/cern.ch/"):
        raise WorkflowError(
            f"standard CERN schedds require the submit directory on AFS: {path}"
        )


def run_condor_command(
    command: list[str], *, cwd: Path
) -> subprocess.CompletedProcess[str]:
    """Run Condor against the normal shared-filesystem schedd pool."""
    bash = shutil.which("bash")
    modulecmd = shutil.which("modulecmd")
    if not bash or not modulecmd:
        raise WorkflowError(
            f"cannot load the standard schedd environment {STANDARD_SUBMIT_MODULE}"
        )
    module_setup = (
        f'eval "$({shlex.quote(modulecmd)} sh load {STANDARD_SUBMIT_MODULE})" '
        '&& exec "$@"'
    )
    return subprocess.run(
        [bash, "-c", module_setup, "standard-condor", *command],
        cwd=cwd,
        text=True,
        capture_output=True,
        check=False,
    )


def write_submit_file(
    path: Path,
    *,
    queue_path: Path,
    runner: Path,
    cfg: Path,
    input_list_dir: Path,
    cmssw_base: Path,
    submit_dir: Path,
    destination_uri: str,
    request_memory: str,
    job_flavour: str,
) -> None:
    queue_fields = ",".join(JOB_FIELDS)
    log_dir = submit_dir / "logs"
    content = f"""universe = vanilla
executable = {condor_quote(runner)}
arguments = {condor_quote(cmssw_base)} {condor_quote(cfg.name)} $(input_list) $(tuple_output) $(nano_output) $(global_tag) $(max_events) $(threads) $(report_every) {condor_quote(destination_uri)}

initialdir = {condor_quote(submit_dir)}
output = {condor_quote(log_dir)}/$(sample_id)_job$(job_id).out
error = {condor_quote(log_dir)}/$(sample_id)_job$(job_id).err
log = {condor_quote(log_dir)}/condor.log

should_transfer_files = YES
when_to_transfer_output = ON_EXIT
transfer_executable = True
transfer_input_files = {condor_quote(cfg)},{condor_quote(input_list_dir)}/$(input_list)
transfer_output_files = ""

request_cpus = $(threads)
request_memory = {request_memory}
+JobFlavour = \"{condor_quote(job_flavour)}\"
notification = Never

queue {queue_fields} from {condor_quote(queue_path)}
"""
    path.write_text(content)

def command_list(args: argparse.Namespace) -> int:
    _, samples = load_manifest(args.manifest)
    print("enabled\tid\tversion\tlabel\tinput_dir")
    for sample in samples:
        enabled = "yes" if sample.get("enabled", True) else "no"
        print(
            f"{enabled}\t{sample['id']}\t{sample['version']}\t"
            f"{sample['label']}\t{sample['input_dir']}"
        )
    return 0


def command_prepare(args: argparse.Namespace) -> int:
    defaults, samples = load_manifest(args.manifest)
    selected = select_samples(samples, args.samples, args.all)

    cfg = args.cfg.resolve()
    runner = args.runner.resolve()
    cmssw_base = args.cmssw_base.resolve()
    for description, path in (("cfg", cfg), ("runner", runner)):
        if not path.is_file():
            raise WorkflowError(f"{description} does not exist: {path}")
    if not (cmssw_base / "src").is_dir():
        raise WorkflowError(f"not a CMSSW project area: {cmssw_base}")

    work_dir = args.work_dir.resolve()
    final_output_dir = (args.output_dir or (work_dir / "output")).resolve()
    submit_dir = (args.submit_dir or default_submit_dir(work_dir)).resolve()
    require_afs(submit_dir)
    destination_uri = (args.output_uri or output_uri(final_output_dir)).rstrip("/")
    if not destination_uri.startswith("root://"):
        raise WorkflowError("--output-uri must be a root:// directory URI")

    work_input_dir = work_dir / "input_lists"
    submit_input_dir = submit_dir / "input_lists"
    submit_log_dir = submit_dir / "logs"
    for directory in (
        work_dir,
        final_output_dir,
        work_input_dir,
        submit_dir,
        submit_input_dir,
        submit_log_dir,
    ):
        directory.mkdir(parents=True, exist_ok=True)

    submit_paths = (
        cfg,
        runner,
        cmssw_base,
        work_dir,
        final_output_dir,
        submit_dir,
    )
    if any(any(character.isspace() for character in str(path)) for path in submit_paths):
        raise WorkflowError("HTCondor paths cannot contain whitespace")

    staged_cfg = submit_dir / cfg.name
    staged_runner = submit_dir / runner.name
    shutil.copy2(cfg, staged_cfg)
    shutil.copy2(runner, staged_runner)
    staged_runner.chmod(staged_runner.stat().st_mode | 0o100)

    rows: list[dict[str, str]] = []
    for sample in selected:
        root_files = discover_root_files(sample["input_dir"])
        label = safe_component(str(sample["label"]))
        version = safe_component(str(sample["version"]))
        global_tag = str(
            resolved_setting(args.global_tag, sample, defaults, "global_tag", "")
        )
        if not global_tag:
            raise WorkflowError(f"global_tag is empty for {sample['id']}")
        max_events = int(
            resolved_setting(args.max_events, sample, defaults, "max_events", -1)
        )
        threads = int(resolved_setting(args.threads, sample, defaults, "threads", 1))
        report_every = int(
            resolved_setting(args.report_every, sample, defaults, "report_every", 100)
        )
        if threads < 1 or report_every < 1:
            raise WorkflowError(f"invalid threads/report_every for {sample['id']}")

        job_id = "00000"
        input_list = f"{sample['id']}_job{job_id}.txt"
        input_text = "\n".join(root_files) + "\n"
        (work_input_dir / input_list).write_text(input_text)
        (submit_input_dir / input_list).write_text(input_text)
        output_stem = f"{label}_{version}.root"
        rows.append(
            {
                "job_id": job_id,
                "sample_id": str(sample["id"]),
                "input_list": input_list,
                "input_count": str(len(root_files)),
                "tuple_output": f"perfTuple_{output_stem}",
                "nano_output": f"perfNano_{output_stem}",
                "global_tag": global_tag,
                "max_events": str(max_events),
                "threads": str(threads),
                "report_every": str(report_every),
            }
        )
        print(f"{sample['id']}: {len(root_files)} files -> 1 job")

    jobs_path = work_dir / "jobs.tsv"
    work_queue_path = work_dir / "condor_queue.csv"
    work_submit_path = work_dir / "submit.sub"
    staged_queue_path = submit_dir / "condor_queue.csv"
    staged_submit_path = submit_dir / "submit.sub"
    write_jobs(jobs_path, rows)
    write_condor_queue(work_queue_path, rows)
    write_condor_queue(staged_queue_path, rows)
    for submit_path in (work_submit_path, staged_submit_path):
        write_submit_file(
            submit_path,
            queue_path=staged_queue_path,
            runner=staged_runner,
            cfg=staged_cfg,
            input_list_dir=submit_input_dir,
            cmssw_base=cmssw_base,
            submit_dir=submit_dir,
            destination_uri=destination_uri,
            request_memory=args.request_memory,
            job_flavour=args.job_flavour,
        )
    (work_dir / "submit_dir.path").write_text(str(submit_dir) + "\n")
    (work_dir / "output_dir.path").write_text(str(final_output_dir) + "\n")

    print(f"prepared {len(rows)} jobs (one job per sample)")
    print(f"jobs:        {jobs_path}")
    print(f"submit:      {staged_submit_path}")
    print(f"logs:        {submit_log_dir}")
    print(f"ROOT output: {final_output_dir}")
    print(f"xrootd:      {destination_uri}")
    print("no jobs were submitted")
    return 0


def read_jobs(work_dir: Path) -> list[dict[str, str]]:
    jobs_path = work_dir / "jobs.tsv"
    try:
        lines = jobs_path.read_text().splitlines()
    except FileNotFoundError as exc:
        raise WorkflowError(f"jobs file does not exist: {jobs_path}") from exc
    rows: list[dict[str, str]] = []
    for line_number, line in enumerate(lines, start=1):
        if not line or line.startswith("#"):
            continue
        values = line.split("\t")
        if len(values) != len(JOB_FIELDS):
            raise WorkflowError(f"malformed {jobs_path}:{line_number}")
        rows.append(dict(zip(JOB_FIELDS, values)))
    if not rows:
        raise WorkflowError(f"no jobs in {jobs_path}")
    return rows


def read_path_marker(work_dir: Path, name: str) -> Path:
    marker = work_dir / name
    try:
        value = marker.read_text().strip()
    except FileNotFoundError as exc:
        raise WorkflowError(f"prepared path marker does not exist: {marker}") from exc
    if not value:
        raise WorkflowError(f"empty prepared path marker: {marker}")
    return Path(value)


def command_submit(args: argparse.Namespace) -> int:
    work_dir = args.work_dir.resolve()
    submit_dir = read_path_marker(work_dir, "submit_dir.path")
    submit_path = submit_dir / "submit.sub"
    if not submit_path.is_file():
        raise WorkflowError(f"submit file does not exist: {submit_path}")
    condor_submit = shutil.which("condor_submit")
    if not condor_submit:
        raise WorkflowError("condor_submit is not available")
    print(f"schedd pool: standard ({STANDARD_SUBMIT_MODULE})")
    completed = run_condor_command(
        [condor_submit, "-terse", str(submit_path)], cwd=submit_dir
    )
    if completed.returncode:
        raise WorkflowError(completed.stderr.strip() or completed.stdout.strip())
    output = completed.stdout.strip()
    print(output)
    match = re.search(r"\b(\d+)\.", output)
    if match:
        (work_dir / "cluster.id").write_text(match.group(1) + "\n")
        print(f"saved cluster id {match.group(1)}")
    return 0

def root_file_is_valid(path: Path) -> bool:
    try:
        import ROOT  # type: ignore
    except ImportError as exc:
        raise WorkflowError(
            "PyROOT is unavailable; run check inside the CMSSW runtime or omit --root-check"
        ) from exc
    root_file = ROOT.TFile.Open(str(path))
    valid = bool(root_file) and not root_file.IsZombie()
    if root_file:
        root_file.Close()
    return valid


def output_summary(
    rows: list[dict[str, str]], output_dir: Path, root_check: bool, verbose: bool
) -> tuple[Counter[str], list[str]]:
    counts: Counter[str] = Counter()
    failures: list[str] = []
    for row in rows:
        paths = [output_dir / row["tuple_output"], output_dir / row["nano_output"]]
        present = [path.is_file() and path.stat().st_size > 0 for path in paths]
        if all(present):
            if root_check and not all(root_file_is_valid(path) for path in paths):
                state = "invalid"
            else:
                state = "complete"
        elif any(present):
            state = "partial"
        else:
            state = "missing"
        counts[state] += 1
        if state != "complete":
            failures.append(f"{row['sample_id']} job {row['job_id']}: {state}")
        elif verbose:
            print(f"{row['sample_id']} job {row['job_id']}: complete")
    return counts, failures


def command_check(args: argparse.Namespace) -> int:
    work_dir = args.work_dir.resolve()
    rows = read_jobs(work_dir)
    output_dir = read_path_marker(work_dir, "output_dir.path")
    counts, failures = output_summary(rows, output_dir, args.root_check, args.verbose)
    print(
        " ".join(
            f"{state}={counts[state]}"
            for state in ("complete", "partial", "missing", "invalid")
        )
    )
    for failure in failures:
        print(failure)
    return 1 if failures else 0


def command_status(args: argparse.Namespace) -> int:
    work_dir = args.work_dir.resolve()
    rows = read_jobs(work_dir)
    submit_dir = read_path_marker(work_dir, "submit_dir.path")
    output_dir = read_path_marker(work_dir, "output_dir.path")
    cluster_id = args.cluster
    if cluster_id is None:
        cluster_path = work_dir / "cluster.id"
        if not cluster_path.is_file():
            raise WorkflowError(
                "no cluster id; pass --cluster or submit this work directory"
            )
        cluster_id = cluster_path.read_text().strip()
    if not cluster_id.isdigit():
        raise WorkflowError(f"invalid cluster id: {cluster_id!r}")
    condor_q = shutil.which("condor_q")
    if not condor_q:
        raise WorkflowError("condor_q is not available")
    print(f"schedd pool: standard ({STANDARD_SUBMIT_MODULE})")
    completed = run_condor_command([condor_q, cluster_id, "-json"], cwd=submit_dir)
    if completed.returncode:
        raise WorkflowError(completed.stderr.strip() or completed.stdout.strip())
    try:
        jobs = json.loads(completed.stdout or "[]")
    except json.JSONDecodeError as exc:
        raise WorkflowError(f"could not parse condor_q output: {exc}") from exc
    names = {
        1: "idle",
        2: "running",
        3: "removing",
        4: "completed",
        5: "held",
        6: "transferring",
        7: "suspended",
    }
    queue_counts = Counter(names.get(job.get("JobStatus"), "unknown") for job in jobs)
    if queue_counts:
        print(
            "queue: "
            + " ".join(
                f"{name}={count}" for name, count in sorted(queue_counts.items())
            )
        )
    else:
        print(f"queue: no active jobs for cluster {cluster_id}")
    counts, _ = output_summary(rows, output_dir, False, False)
    print(
        "outputs: "
        + " ".join(
            f"{state}={counts[state]}"
            for state in ("complete", "partial", "missing")
        )
    )
    print(f"logs: {submit_dir / 'logs'}")
    return 0


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--manifest", type=Path, default=DEFAULT_MANIFEST, help="sample manifest JSON"
    )
    subparsers = parser.add_subparsers(dest="command", required=True)

    list_parser = subparsers.add_parser("list", help="list manifest samples")
    list_parser.set_defaults(function=command_list)

    prepare = subparsers.add_parser(
        "prepare", help="discover inputs and create one HTCondor job per sample"
    )
    prepare.add_argument("samples", nargs="*", help="sample ids to prepare")
    prepare.add_argument("--all", action="store_true", help="prepare every enabled sample")
    prepare.add_argument("--work-dir", type=Path, default=DEFAULT_WORK_DIR)
    prepare.add_argument("--submit-dir", type=Path, help="AFS staging and log directory")
    prepare.add_argument("--output-dir", type=Path, help="mounted EOS ROOT output directory")
    prepare.add_argument("--output-uri", help="root:// URI corresponding to --output-dir")
    prepare.add_argument("--cfg", type=Path, default=DEFAULT_CFG)
    prepare.add_argument("--runner", type=Path, default=DEFAULT_RUNNER)
    prepare.add_argument("--cmssw-base", type=Path, default=REPO_ROOT.parents[1])
    prepare.add_argument("--global-tag")
    prepare.add_argument("--max-events", type=int)
    prepare.add_argument("--threads", type=positive_int)
    prepare.add_argument("--report-every", type=positive_int)
    prepare.add_argument("--request-memory", default="4GB")
    prepare.add_argument("--job-flavour", default="tomorrow")
    prepare.set_defaults(function=command_prepare)

    for name, function, help_text in (
        ("submit", command_submit, "submit a prepared work directory"),
        ("status", command_status, "show queue and output status"),
        ("check", command_check, "validate expected output files"),
    ):
        subparser = subparsers.add_parser(name, help=help_text)
        subparser.add_argument("--work-dir", type=Path, default=DEFAULT_WORK_DIR)
        subparser.set_defaults(function=function)

    status = subparsers.choices["status"]
    status.add_argument("--cluster", help="HTCondor cluster id")

    check = subparsers.choices["check"]
    check.add_argument("--root-check", action="store_true", help="open files with PyROOT")
    check.add_argument("--verbose", action="store_true")
    return parser


def main() -> int:
    args = build_parser().parse_args()
    if args.command == "prepare" and args.all and args.samples:
        raise WorkflowError("do not combine explicit sample ids with --all")
    return args.function(args)


if __name__ == "__main__":
    try:
        sys.exit(main())
    except WorkflowError as exc:
        print(f"error: {exc}", file=sys.stderr)
        sys.exit(2)
    except subprocess.CalledProcessError as exc:
        print(f"error: command failed with exit code {exc.returncode}", file=sys.stderr)
        sys.exit(exc.returncode or 1)
