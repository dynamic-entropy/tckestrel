from dataclasses import replace
import json
import os
import shutil
import tarfile
from pathlib import Path

import pytest
from helpers import dump_controller, set_x509_proxy, write_link_campaign
from tckestrel.cache import PrefixCache
from tckestrel.backends.condor import (
    Q_AF_ATTRS,
    CondorError,
    RecordingCondor,
    campaign_constraint,
    condor_argv,
    job_from_q_fields,
)
from tckestrel.jdl import (
    JdlError,
    batch_paths,
    batch_submit_text,
    wall_time_mins,
    write_batch,
)
from tckestrel.scheduler import JobSpec, scoped_job_id
from tckestrel.config import DEFAULT_CMSSW, load_config
from tckestrel.payload import Payload
from tckestrel.rucio_backend import MappingBackend
from tckestrel.stamp_proc import stamp
import tckestrel.submit as submit
from tckestrel.submit import SubmitError, submit_cell, submit_plan

CERN_LFN = "/store/mc/PREMIX/cern-fnal.root"
CERN_PFN = "root://eoscms.cern.ch:1094//eos/cms/store/mc/PREMIX/cern-fnal.root"
FNAL_PFN = (
    "root://cmsxrootd.fnal.gov:1094//pnfs/fnal.gov/usr/cms/WAX/11"
    "/store/mc/PREMIX/fnal-cern.root"
)


def _campaign_backend() -> MappingBackend:
    return MappingBackend(
        {
            CERN_LFN: CERN_PFN,
            "/store/mc/PREMIX/cern-kit.root": CERN_PFN.replace("cern-fnal", "cern-kit"),
            "/store/mc/PREMIX/cern-ucsd.root": CERN_PFN.replace("cern-fnal", "cern-ucsd"),
            "/store/mc/PREMIX/fnal-cern.root": FNAL_PFN,
            "/store/mc/PREMIX/fnal-kit-a.root": FNAL_PFN.replace("fnal-cern", "fnal-kit-a"),
            "/store/mc/PREMIX/fnal-kit-b.root": FNAL_PFN.replace("fnal-cern", "fnal-kit-b"),
            "/store/mc/PREMIX/fnal-ucsd.root": FNAL_PFN.replace("fnal-cern", "fnal-ucsd"),
        }
    )


def _payload(tmp_path: Path) -> Payload:
    binary = tmp_path / "xrdhover"
    binary.write_text("#!/bin/sh\n", encoding="utf-8")
    binary.chmod(0o755)
    return Payload(path=binary, version="0.6.1", arch="linux-amd64", fetched=False)


def _items(text: str) -> dict[str, str]:
    items: dict[str, str] = {}
    for line in text.splitlines():
        if line.startswith("queue ") or "=" not in line:
            continue
        key, value = line.split("=", 1)
        items[key.strip()] = value.strip()
    return items


def _header(spec: JobSpec, rows: Path) -> dict[str, str]:
    """Header of the one submit description for this slot."""
    executable = spec.job_dir / "run_xrdhover.sh"
    if spec.executable.resolve() != executable.resolve():
        spec = replace(spec, executable=executable)
    if spec.max_wall_time_mins is None:
        spec = replace(spec, max_wall_time_mins=134)
    text, _rows = batch_submit_text([spec], rows)
    return _items(text)


def _spec(tmp_path: Path) -> JobSpec:
    job_dir = tmp_path / "job"
    job_dir.mkdir(exist_ok=True)
    return JobSpec(
        executable=job_dir / "run_xrdhover.sh",
        job_dir=job_dir,
        dest="T1_US_FNAL",
        campaign_id="test-6cell",
        source="T2_CH_CERN",
        run_id="test-6cell/T2_CH_CERN__T1_US_FNAL",
        job_id="job.0",
        rate_gbps=0.1,
        payload=tmp_path / "xrdhover",
        cmssw=DEFAULT_CMSSW,
    )


def test_wall_time_mins_rounds_up() -> None:
    assert wall_time_mins(7200) == 120
    assert wall_time_mins(8) == 1
    assert wall_time_mins(61) == 2
    with pytest.raises(JdlError):
        wall_time_mins(0)


def test_submit_module_does_not_import_condor() -> None:
    source = Path(submit.__file__).read_text(encoding="utf-8")
    assert "tckestrel.backends.condor" not in source


def _condor_row_fields(line: str, columns: int = 8) -> list[str]:
    """Split one queue-from row the way condor_submit does.

    The default separators are comma, space, and tab. A row that contains
    U+001F is split only on that character. Each column is then trimmed.
    """
    item = line.rstrip("\r\n").strip(" \t")
    seps = "\x1f" if "\x1f" in item else ", \t"
    values = [item]
    while len(values) < columns:
        prev = values[-1]
        end = next((index for index, char in enumerate(prev) if char in seps), None)
        if end is None:
            values.append("")
            continue
        values[-1] = prev[:end].rstrip(" \t")
        values.append(prev[end + 1 :].lstrip(" \t"))
    return values


def test_batch_text_keeps_each_slot_on_its_own_row(tmp_path: Path) -> None:
    event_log = tmp_path / "run" / "condor.log"
    first_dir = tmp_path / "jobs" / "0" / "10"
    second_dir = tmp_path / "jobs" / "7" / "11"
    payload = tmp_path / "xrdhover"
    first = replace(
        _spec(tmp_path),
        job_dir=first_dir,
        executable=first_dir / "run_xrdhover.sh",
        event_log=event_log,
        payload=payload,
        max_wall_time_mins=134,
        proc_index=0,
    )
    second = replace(
        first,
        job_dir=second_dir,
        executable=second_dir / "run_xrdhover.sh",
        source="T1_US_FNAL",
        dest="T1_DE_KIT",
        run_id="T1_US_FNAL__T1_DE_KIT",
        job_id="other",
        max_wall_time_mins=164,
        proc_index=7,
    )
    rows_path = tmp_path / "run" / "batches" / "10.rows"
    text, rows = batch_submit_text([first, second], rows_path)
    def item(key: str) -> str:
        found = [
            line.split("=", 1)[1].strip()
            for line in text.splitlines()
            if line.split("=", 1)[0].strip() == key
        ]
        assert len(found) == 1
        return found[0]

    lines = text.splitlines()
    assert sum(line.startswith("universe") for line in lines) == 1
    queue = [line for line in lines if line.startswith("queue")]
    assert queue == [
        "queue idir, source, dest, runid, jobid, wall, idx, rate from " + str(rows_path)
    ]
    assert item("initialdir") == "$(idir)"
    assert item("executable") == "$(idir)/run_xrdhover.sh"
    assert "job.json" in item("transfer_input_files")
    assert "files_$(idx).txt" in item("transfer_input_files")
    assert "stamp_proc.py" in item("transfer_input_files")
    assert "$(idir)" not in item("transfer_input_files")
    assert str(payload) in item("transfer_input_files")
    assert item("log") == str(event_log)
    assert "TARGET.GLIDEIN_CMSSite == MY.DESIRED_Sites" in item("requirements")
    assert item("+DESIRED_Sites") == '"$(dest)"'
    assert item("+TckestrelJobId") == '"$(jobid)"'
    assert item("+MaxWallTimeMins") == "$(wall)"
    assert item("environment") == '"TCKESTREL_INDEX=$(idx)"'
    assert '"T1_US_FNAL"' not in text
    assert '"T1_DE_KIT"' not in text
    parsed = [_condor_row_fields(line) for line in rows.splitlines()]
    assert parsed[0] == [
        str(first_dir),
        "T2_CH_CERN",
        "T1_US_FNAL",
        first.run_id,
        scoped_job_id(first.run_id, first.campaign_id, 0),
        "134",
        "0",
        "0.1",
    ]
    assert parsed[1] == [
        str(second_dir),
        "T1_US_FNAL",
        "T1_DE_KIT",
        second.run_id,
        scoped_job_id(second.run_id, second.campaign_id, 7),
        "164",
        "7",
        "0.1",
    ]


def test_batch_row_keeps_a_space_inside_the_campaign_id(tmp_path: Path) -> None:
    job_dir = tmp_path / "jobs" / "0" / "10"
    spec = replace(
        _spec(tmp_path),
        job_dir=job_dir,
        executable=job_dir / "run_xrdhover.sh",
        campaign_id="WAN test",
        max_wall_time_mins=134,
    )
    _text, rows = batch_submit_text([spec], tmp_path / "rows")
    fields = _condor_row_fields(rows.splitlines()[0])
    assert fields[4] == scoped_job_id(spec.run_id, "WAN test", spec.proc_index)
    assert " " in fields[4]
    assert fields[5] == "134"
    assert fields[6] == "0"


def _classad_string(literal: str) -> str:
    """Value of a ClassAd double-quoted string. ``\\t`` is a tab."""
    escapes = {"\\": "\\", '"': '"', "n": "\n", "r": "\r", "t": "\t"}
    out: list[str] = []
    index = 0
    while index < len(literal):
        if literal[index] == "\\" and index + 1 < len(literal):
            out.append(escapes.get(literal[index + 1], literal[index + 1]))
            index += 2
            continue
        out.append(literal[index])
        index += 1
    return "".join(out)


def test_batch_row_escapes_a_quote_in_the_campaign_id(tmp_path: Path) -> None:
    job_dir = tmp_path / "jobs" / "0" / "10"
    spec = replace(
        _spec(tmp_path),
        job_dir=job_dir,
        executable=job_dir / "run_xrdhover.sh",
        campaign_id='WAN"test',
        max_wall_time_mins=134,
    )
    _text, rows = batch_submit_text([spec], tmp_path / "rows")
    fields = _condor_row_fields(rows.splitlines()[0])
    job_id = scoped_job_id(spec.run_id, 'WAN"test', spec.proc_index)
    assert '"' in job_id
    assert _classad_string(fields[4]) == job_id


def test_batch_row_file_keeps_an_internal_space(tmp_path: Path) -> None:
    spec = replace(_spec(tmp_path), max_wall_time_mins=134)
    rows = tmp_path / "WAN test" / "rows"
    text, _itemdata = batch_submit_text([spec], rows)
    assert text.splitlines()[-1].endswith(f"from {rows}")


def test_batch_row_file_rejects_a_newline(tmp_path: Path) -> None:
    spec = replace(_spec(tmp_path), max_wall_time_mins=134)
    with pytest.raises(JdlError, match="newline"):
        batch_submit_text([spec], tmp_path / "rows\nbad")


def test_same_leaf_in_different_directories_keeps_two_batch_files(tmp_path: Path) -> None:
    event_log = tmp_path / "run" / "condor.log"
    first_dir = tmp_path / "a" / "job"
    second_dir = tmp_path / "b" / "job"
    first = replace(
        _spec(tmp_path),
        job_dir=first_dir,
        executable=first_dir / "run_xrdhover.sh",
        event_log=event_log,
        max_wall_time_mins=134,
    )
    second = replace(
        first,
        job_dir=second_dir,
        executable=second_dir / "run_xrdhover.sh",
    )
    first_sub = write_batch([first])
    second_sub = write_batch([second])
    assert first_sub != second_sub
    assert str(first_dir) in first_sub.with_suffix(".rows").read_text(encoding="utf-8")
    assert str(second_dir) in second_sub.with_suffix(".rows").read_text(encoding="utf-8")


def test_batch_row_escapes_a_backslash_in_the_campaign_id(tmp_path: Path) -> None:
    job_dir = tmp_path / "jobs" / "WAN\\test" / "10"
    spec = replace(
        _spec(tmp_path),
        job_dir=job_dir,
        executable=job_dir / "run_xrdhover.sh",
        campaign_id="WAN\\test",
        max_wall_time_mins=134,
    )
    _text, rows = batch_submit_text([spec], tmp_path / "rows")
    fields = _condor_row_fields(rows.splitlines()[0])
    job_id = scoped_job_id(spec.run_id, "WAN\\test", spec.proc_index)
    assert "\\" in job_id
    assert _classad_string(fields[4]) == job_id
    assert fields[0] == str(job_dir)
    assert fields[0].count("\\") == str(job_dir).count("\\")
    assert fields[6] == "0"


def test_chunks_keep_their_rows_when_directories_share_a_name(tmp_path: Path) -> None:
    event_log = tmp_path / "run" / "condor.log"
    first_dir = tmp_path / "jobs" / "T2_CH_CERN__T1_US_FNAL" / "0"
    second_dir = tmp_path / "jobs" / "T2_CH_CERN__T1_DE_KIT" / "0"
    first = replace(
        _spec(tmp_path),
        job_dir=first_dir,
        executable=first_dir / "run_xrdhover.sh",
        event_log=event_log,
        max_wall_time_mins=134,
    )
    second = replace(
        first,
        job_dir=second_dir,
        executable=second_dir / "run_xrdhover.sh",
        dest="T1_DE_KIT",
        run_id="T2_CH_CERN__T1_DE_KIT",
    )
    first_sub = write_batch([first])
    second_sub = write_batch([second])
    assert first_sub == batch_paths(first)[0]
    assert second_sub == batch_paths(second)[0]
    assert first_sub != second_sub
    assert str(first_dir) in first_sub.with_suffix(".rows").read_text(encoding="utf-8")
    assert str(second_dir) in second_sub.with_suffix(".rows").read_text(encoding="utf-8")


def test_batch_rejects_an_executable_outside_the_slot_directory(tmp_path: Path) -> None:
    outside = tmp_path / "bin" / "run_xrdhover.sh"
    first_dir = tmp_path / "jobs" / "0" / "10"
    second_dir = tmp_path / "jobs" / "1" / "11"
    first = replace(
        _spec(tmp_path),
        job_dir=first_dir,
        executable=outside,
        max_wall_time_mins=134,
    )
    second = replace(
        first,
        job_dir=second_dir,
        proc_index=1,
        max_wall_time_mins=164,
    )
    with pytest.raises(JdlError, match="slot directory"):
        batch_submit_text([first, second], tmp_path / "rows")


def test_batch_row_carries_the_wall(tmp_path: Path) -> None:
    spec = replace(_spec(tmp_path), max_wall_time_mins=120)
    _text, rows = batch_submit_text([spec], tmp_path / "rows")
    assert _condor_row_fields(rows.splitlines()[0])[5] == "120"


def test_batch_header_contract(tmp_path: Path) -> None:
    spec = replace(_spec(tmp_path), max_wall_time_mins=134)
    text, rows = batch_submit_text([spec], tmp_path / "rows")
    items = _items(text)
    assert items["universe"] == "vanilla"
    assert items["executable"] == "$(idir)/run_xrdhover.sh"
    assert items["transfer_executable"] == "true"
    assert items["arguments"] == f"-C {DEFAULT_CMSSW} -- run job.json"
    assert items["transfer_input_files"] == (
        "job.json, files_$(idx).txt, stamp_proc.py, "
        f"{tmp_path / 'xrdhover'}"
    )
    assert items["+DesiredOS"] == "REQUIRED_OS"
    assert items["should_transfer_files"] == "YES"
    assert items["should_transfer_output"] == "YES"
    assert items["when_to_transfer_output"] == "ON_EXIT_OR_EVICT"
    assert items["initialdir"] == "$(idir)"
    assert items["output"] == "logs/$(Cluster).$(Process).out"
    assert items["error"] == "logs/$(Cluster).$(Process).err"
    assert items["log"] == "logs/$(Cluster).$(Process).log"
    assert items["job_machine_attrs"] == "GLIDEIN_CMSSite"
    assert "x509userproxy" not in items
    assert "use_x509userproxy" not in items
    assert items["+DESIRED_Sites"] == '"$(dest)"'
    assert items["+REQUIRED_OS"] == '"rhel9"'
    assert items["+TckestrelCampaign"] == '"test-6cell"'
    assert items["+TckestrelSource"] == '"$(source)"'
    assert items["+TckestrelDest"] == '"$(dest)"'
    assert items["+TckestrelRunId"] == '"$(runid)"'
    assert items["+TckestrelJobId"] == '"$(jobid)"'
    assert items["+MaxWallTimeMins"] == "$(wall)"
    assert items["request_cpus"] == "1"
    assert items["request_memory"] == "1024MB"
    assert items["request_disk"] == "2048MB"
    assert items["keep_claim_idle"] == "600"
    assert items["requirements"] == (
        '(TARGET.GLIDEIN_CMSSite == MY.DESIRED_Sites)'
        ' && (TARGET.Arch == "X86_64") && (TARGET.OpSys == "LINUX")'
    )
    assert items["want_io_proxy"] == "true"
    assert "accounting_group" not in items
    assert items["environment"] == '"TCKESTREL_INDEX=$(idx)"'
    assert text.splitlines()[-1] == (
        "queue idir, source, dest, runid, jobid, wall, idx, rate from "
        + str(tmp_path / "rows")
    )
    fields = _condor_row_fields(rows.splitlines()[0])
    assert fields[2] == "T1_US_FNAL"
    assert fields[4] == "test-6cell/T2_CH_CERN__T1_US_FNAL__test-6cell__0"
    assert fields[5] == "134"
    assert fields[6] == "0"


def test_batch_row_uses_proc_index(tmp_path: Path) -> None:
    spec = replace(
        _spec(tmp_path),
        proc_index=4,
        job_id="test-6cell/T2_CH_CERN__T1_US_FNAL__4",
        max_wall_time_mins=134,
    )
    text, rows = batch_submit_text([spec], tmp_path / "rows")
    items = _items(text)
    assert "files_$(idx).txt" in items["transfer_input_files"]
    assert "files_4.txt" not in items["transfer_input_files"]
    assert items["environment"] == '"TCKESTREL_INDEX=$(idx)"'
    fields = _condor_row_fields(rows.splitlines()[0])
    assert fields[4] == "test-6cell/T2_CH_CERN__T1_US_FNAL__test-6cell__4"
    assert fields[6] == "4"


def test_submit_cell_records_the_requested_index(
    tmp_path: Path, monkeypatch: object
) -> None:
    set_x509_proxy(tmp_path, monkeypatch)
    campaign = write_link_campaign(
        tmp_path, n_files=2, file_bytes=122_500_000_000, rate_gbps=0.2
    )
    matrix = tmp_path / "matrix.csv"
    matrix.write_text("source,T1_US_FNAL\nT2_CH_CERN,0.2\n", encoding="utf-8")
    yaml_path = dump_controller(
        tmp_path / "controller.yaml",
        matrix=matrix,
        plan={"target_rate_gbps": 0.1, "read_size_bytes": 1},
    )
    config = load_config(yaml_path)
    backend = MappingBackend(
        lambda rse, lfns: {
            lfn: f"root://eoscms.cern.ch:1094//eos/cms{lfn}" for lfn in lfns
        }
    )
    out = tmp_path / "job"
    result = submit_cell(
        config,
        "T2_CH_CERN",
        "T1_US_FNAL",
        job_id="T2_CH_CERN__T1_US_FNAL__1",
        out_dir=out,
        backend=backend,
        cache=PrefixCache(tmp_path / "cache.json"),
        payload=_payload(tmp_path),
        submit=False,
        index=1,
    )
    assert result.submit_file is not None
    text = result.submit_file.read_text(encoding="utf-8")
    fields = _condor_row_fields(
        result.submit_file.with_suffix(".rows").read_text(encoding="utf-8").splitlines()[0]
    )
    assert "TCKESTREL_INDEX=$(idx)" in text
    assert "TCKESTREL_WALL_S" not in text
    assert "TCKESTREL_NJOBS" not in text
    assert result.rendered.workload["duration"] == "9800s"
    assert _items(text)["+MaxWallTimeMins"] == "$(wall)"
    assert fields[5] == "164"
    assert fields[6] == "1"
    assert fields[7] == "0.1"
    assert _items(text)["+TckestrelRateGbps"] == "$(rate)"
    assert "files_$(idx).txt" in text
    assert "files_0.txt" not in text
    assert fields[4] == "T2_CH_CERN__T1_US_FNAL__x__1"
    assert (out / "files_1.txt").is_file()
    assert not (out / "files_0.txt").exists()
    assert "arguments" in text and f"-C {DEFAULT_CMSSW}" in text
    assert "run job.json" in text


def test_batch_header_includes_proxy(tmp_path: Path) -> None:
    proxy = tmp_path / "x509up"
    proxy.write_text("proxy", encoding="utf-8")
    spec = JobSpec(
        executable=tmp_path / "xrdhover",
        job_dir=tmp_path / "job",
        dest="T1_US_FNAL",
        campaign_id="c",
        source="S",
        run_id="c/S__T1_US_FNAL",
        job_id="1",
        rate_gbps=0.1,
        proxy=proxy,
    )
    items = _header(spec, tmp_path / "rows")
    assert items["use_x509userproxy"] == "true"
    assert items["x509userproxy"] == str(proxy)


def test_batch_header_includes_xrd_loglevel(tmp_path: Path) -> None:
    spec = JobSpec(
        executable=tmp_path / "xrdhover",
        job_dir=tmp_path / "job",
        dest="T1_US_FNAL",
        campaign_id="c",
        source="S",
        run_id="c/S__T1_US_FNAL",
        job_id="1",
        rate_gbps=0.1,
        xrd_loglevel="Debug",
    )
    items = _header(spec, tmp_path / "rows")
    assert items["environment"] == '"TCKESTREL_INDEX=$(idx) XRD_LOGLEVEL=Debug"'


def test_batch_header_includes_accounting_group(tmp_path: Path) -> None:
    spec = JobSpec(
        executable=tmp_path / "xrdhover",
        job_dir=tmp_path / "job",
        dest="T1_US_FNAL",
        campaign_id="c",
        source="S",
        run_id="c/S__T1_US_FNAL",
        job_id="1",
        rate_gbps=0.1,
        accounting_group="group_CMS.analysis",
    )
    items = _header(spec, tmp_path / "rows")
    assert items["accounting_group"] == "group_CMS.analysis"
    assert items["+AccountingGroup"] == '"group_CMS.analysis"'


def test_bare_accounting_group_sets_group_user(tmp_path: Path) -> None:
    spec = JobSpec(
        executable=tmp_path / "xrdhover",
        job_dir=tmp_path / "job",
        dest="T1_UK_RAL",
        campaign_id="c",
        source="S",
        run_id="c/S__T1_UK_RAL",
        job_id="1",
        rate_gbps=0.1,
        accounting_group="highprio",
        accounting_group_user="operator",
    )
    items = _header(spec, tmp_path / "rows")
    assert items["accounting_group"] == "highprio"
    assert items["accounting_group_user"] == "operator"
    assert "+AccountingGroup" not in items


def test_batch_header_uses_spec_arch(tmp_path: Path) -> None:
    spec = JobSpec(
        executable=tmp_path / "xrdhover",
        job_dir=tmp_path / "job",
        dest="T1_US_FNAL",
        campaign_id="c",
        source="S",
        run_id="c/S__T1_US_FNAL",
        job_id="1",
        rate_gbps=0.1,
        arch="aarch64",
        opsys="LINUX",
    )
    assert _header(spec, tmp_path / "rows")["requirements"] == (
        '(TARGET.GLIDEIN_CMSSite == MY.DESIRED_Sites)'
        ' && (TARGET.Arch == "aarch64") && (TARGET.OpSys == "LINUX")'
    )


def test_condor_argv_remote_pool() -> None:
    assert condor_argv(
        "condor_submit", "job.sub", pool="collector.example.org"
    ) == ["condor_submit", "-pool", "collector.example.org", "job.sub"]
    assert condor_argv(
        "condor_q", "-af", "JobStatus", pool="collector.example.org"
    ) == ["condor_q", "-pool", "collector.example.org", "-af", "JobStatus"]
    assert condor_argv(
        "condor_submit",
        "job.sub",
        pool="collector.example.org",
        schedd="schedd.cern.ch",
    ) == [
        "condor_submit",
        "-pool",
        "collector.example.org",
        "-name",
        "schedd.cern.ch",
        "job.sub",
    ]
    assert condor_argv(
        "condor_submit",
        "job.sub",
        pool="collector.example.org",
        schedd="schedd.cern.ch",
        spool=True,
    ) == [
        "condor_submit",
        "-pool",
        "collector.example.org",
        "-name",
        "schedd.cern.ch",
        "-spool",
        "job.sub",
    ]


def test_campaign_constraint() -> None:
    assert campaign_constraint("camp") == 'TckestrelCampaign == "camp"'
    assert campaign_constraint("camp", dest="T1_US_FNAL") == (
        'TckestrelCampaign == "camp" && TckestrelDest == "T1_US_FNAL"'
    )
    assert campaign_constraint("camp", "T2_CH_CERN", "T1_US_FNAL") == (
        'TckestrelCampaign == "camp" && TckestrelSource == "T2_CH_CERN" '
        '&& TckestrelDest == "T1_US_FNAL"'
    )


def test_job_from_q_fields_chirp() -> None:
    job = job_from_q_fields(
        [
            "1391501",
            "0",
            "2",
            "T2_ES_CIEMAT",
            "T2_CH_CERN",
            "rate-hold-n1",
            "T2_ES_CIEMAT",
            "T2_CH_CERN__T2_ES_CIEMAT",
            "T2_CH_CERN__T2_ES_CIEMAT",
        ]
    )
    assert job is not None
    assert job.id == "1391501.0"
    assert job.status == "Running"
    assert job.dest == "T2_ES_CIEMAT"
    assert job.chirp_achieved_rate is None
    assert job.chirp_bytes_total is None


def test_job_from_q_fields_undefined_chirp() -> None:
    job = job_from_q_fields(
        [
            "100",
            "0",
            "1",
            "T2_ES_CIEMAT",
            "T2_CH_CERN",
            "rate-hold-n1",
            "T2_ES_CIEMAT",
            "T2_CH_CERN__T2_ES_CIEMAT",
            "T2_CH_CERN__T2_ES_CIEMAT",
        ]
    )
    assert job is not None
    assert job.status == "Idle"
    assert job.chirp_achieved_rate is None
    assert job.chirp_target_rate is None
    assert job.chirp_bytes_total is None
    assert job.glidein_site is None
    assert job.memory_usage_mb is None
    assert job.hold_reason is None


def test_job_from_q_fields_resource_and_hold_reason() -> None:
    job = job_from_q_fields(
        [
            "1391501",
            "0",
            "2",
            "T2_ES_CIEMAT",
            "T2_CH_CERN",
            "rate-hold-n1",
            "T2_ES_CIEMAT",
            "T2_CH_CERN__T2_ES_CIEMAT",
            "T2_CH_CERN__T2_ES_CIEMAT",
            "T2_ES_CIEMAT",
            "412",
            "400000",
            "1024",
            "0.35",
            "1",
            "120000",
            "2097152",
            "undefined",
            "12.5",
            "3.1",
            "180.2",
            "undefined",
            "0.4",
            "undefined",
            "undefined",
            "undefined",
            "slot1@wn-a.example",
            "slot1@wn-old.example",
            "/data/T0-T1/run/jobs/T2_CH_CERN__T2_ES_CIEMAT/0/1",
            "undefined",
        ]
    )
    assert job is not None
    assert job.status == "Running"
    assert job.remote_host == "slot1@wn-a.example"
    assert job.iwd == "/data/T0-T1/run/jobs/T2_CH_CERN__T2_ES_CIEMAT/0/1"
    assert job.glidein_site == "T2_ES_CIEMAT"
    assert job.memory_usage_mb == 412
    assert job.resident_set_kb == 400000
    assert job.request_memory_mb == 1024
    assert job.cpus_usage == 0.35
    assert job.request_cpus == 1
    assert job.disk_usage_kb == 120000
    assert job.request_disk_kb == 2097152
    assert job.hold_reason_code is None
    assert job.hold_reason is None
    assert job.remote_user_cpu == 12.5
    assert job.remote_sys_cpu == 3.1
    assert job.remote_wall_s == 180.2


def test_job_from_q_fields_held_reason_keeps_spaces() -> None:
    job = job_from_q_fields(
        [
            "100",
            "0",
            "5",
            "T2_ES_CIEMAT",
            "T2_CH_CERN",
            "rate-hold-n1",
            "T2_ES_CIEMAT",
            "T2_CH_CERN__T2_ES_CIEMAT",
            "T2_CH_CERN__T2_ES_CIEMAT",
            "undefined",
            "1100",
            "undefined",
            "1024",
            "undefined",
            "1",
            "undefined",
            "2097152",
            "34",
            "undefined",
            "undefined",
            "undefined",
            "127",
            "undefined",
            "1700000900",
            "0.1",
            "1700000000",
            "undefined",
            "slot1@wn-a.example",
            "undefined",
            "Error from slot1: job used too much memory",
        ]
    )
    assert job is not None
    assert job.status == "Held"
    assert job.hold_reason_code == 34
    assert job.exit_code == 127
    assert job.rate_gbps == 0.1
    assert job.job_start_date == 1700000000
    assert job.status_date == 1700000900
    assert job.hold_reason == "Error from slot1: job used too much memory"
    assert job.request_memory_mb == 1024


def test_only_a_job_that_failed_early_stays_in_the_queue(tmp_path: Path) -> None:
    spec = replace(_spec(tmp_path), max_wall_time_mins=1)
    text, _rows = batch_submit_text([spec], tmp_path / "rows")
    assert _items(text)["leave_in_queue"] == (
        "JobStatus == 4 && (ExitCode =?= 3 || ExitCode =?= 2 || ExitCode =?= 127"
        " || RemoteWallClockTime < 90) && time() - CompletionDate < 900"
    )
    # -spool keeps every finished job until its output is fetched.
    text, _rows = batch_submit_text([spec], tmp_path / "rows", spool=True)
    assert "leave_in_queue" not in _items(text)


def test_a_finished_job_reports_the_worker_it_ran_on() -> None:
    fields = dict.fromkeys(Q_AF_ATTRS, "undefined")
    fields.update(ClusterId="1", ProcId="0", LastRemoteHost="slot1@wn-a.example")
    ended = job_from_q_fields(list({**fields, "JobStatus": "4"}.values()))
    idle = job_from_q_fields(list({**fields, "JobStatus": "1"}.values()))
    assert ended is not None and ended.remote_host == "slot1@wn-a.example"
    assert idle is not None and idle.remote_host is None


def test_job_from_q_fields_short_line() -> None:
    assert job_from_q_fields(["100", "0"]) is None


def test_job_status_seven_is_suspended() -> None:
    job = job_from_q_fields(
        [
            "10",
            "0",
            "7",
            "T1_US_FNAL",
            "T2_CH_CERN",
            "c",
            "T1_US_FNAL",
            "T2_CH_CERN__T1_US_FNAL",
            "T2_CH_CERN__T1_US_FNAL__3",
        ]
    )
    assert job is not None
    assert job.status == "Suspended"
    assert job.job_id == "T2_CH_CERN__T1_US_FNAL__3"


def test_submit_cell_dry_run_writes_sub(
    fixtures_dir: Path, tmp_path: Path, monkeypatch: object
) -> None:
    proxy = set_x509_proxy(tmp_path, monkeypatch)
    config = load_config(fixtures_dir / "controller.yaml")
    recorder = RecordingCondor()
    result = submit_cell(
        config,
        "T2_CH_CERN",
        "T1_US_FNAL",
        job_id="dry.0",
        out_dir=tmp_path / "job",
        backend=MappingBackend({CERN_LFN: CERN_PFN}),
        cache=PrefixCache(tmp_path / "cache.json"),
        condor=recorder,
        payload=_payload(tmp_path),
        submit=False,
    )
    assert result.result is None
    assert recorder.submitted == []
    assert result.submit_file is not None
    text = result.submit_file.read_text(encoding="utf-8")
    rows = result.submit_file.with_suffix(".rows").read_text(encoding="utf-8")
    assert "run job.json" in text
    assert "+DESIRED_Sites" in text
    assert '"$(dest)"' in text
    assert "T1_US_FNAL" in rows
    assert "$(idir)/run_xrdhover.sh" in text
    assert str(result.spec.job_dir) in rows
    assert (tmp_path / "job" / "job.json").is_file()
    assert (tmp_path / "job" / "files_0.txt").is_file()
    assert (tmp_path / "job" / "logs").is_dir()
    assert (tmp_path / "job" / "run_xrdhover.sh").is_file()
    assert "run_xrdhover.sh" in text
    assert f"-C {DEFAULT_CMSSW}" in text
    assert "xrdhover" in text
    assert "logs/$(Cluster).$(Process).out" in text
    assert str((fixtures_dir / "run" / "condor.log").resolve()) in text
    assert "when_to_transfer_output" in text
    assert "request_memory" in text
    assert "keep_claim_idle" in text
    assert "600" in text
    assert "X86_64" in text
    assert "x509userproxy" in text
    assert str(proxy) in text


def test_submit_cell_honors_keep_claim_idle_s(
    fixtures_dir: Path, tmp_path: Path, monkeypatch: object
) -> None:
    set_x509_proxy(tmp_path, monkeypatch)
    config = load_config(fixtures_dir / "controller.yaml")
    config = replace(
        config, submit=replace(config.submit, keep_claim_idle_s=0)
    )
    result = submit_cell(
        config,
        "T2_CH_CERN",
        "T1_US_FNAL",
        job_id="idle.0",
        out_dir=tmp_path / "job",
        backend=MappingBackend({CERN_LFN: CERN_PFN}),
        cache=PrefixCache(tmp_path / "cache.json"),
        payload=_payload(tmp_path),
        submit=False,
    )
    assert result.spec.keep_claim_idle_s == 0
    assert result.submit_file is not None
    assert _items(result.submit_file.read_text(encoding="utf-8"))["keep_claim_idle"] == "0"


def test_submit_cell_writes_yaml_arch(
    fixtures_dir: Path, tmp_path: Path, monkeypatch: object
) -> None:
    set_x509_proxy(tmp_path, monkeypatch)
    shutil.copytree(fixtures_dir / "prepare", tmp_path / "prepare")
    yaml_path = dump_controller(
        tmp_path / "controller.yaml",
        campaign_id="arch",
        matrix=fixtures_dir / "one_link.csv",
        submit={"requirements": {"arch": "X86_64"}},
    )
    config = load_config(yaml_path)
    result = submit_cell(
        config,
        "T2_CH_CERN",
        "T1_US_FNAL",
        job_id="arch.0",
        out_dir=tmp_path / "job",
        backend=MappingBackend({CERN_LFN: CERN_PFN}),
        cache=PrefixCache(tmp_path / "cache.json"),
        payload=_payload(tmp_path),
        submit=False,
    )
    assert result.spec.arch == "X86_64"
    assert result.submit_file is not None
    assert 'TARGET.Arch == "X86_64"' in result.submit_file.read_text(encoding="utf-8")


def test_submit_cell_sets_xrd_loglevel(
    fixtures_dir: Path, tmp_path: Path, monkeypatch: object
) -> None:
    set_x509_proxy(tmp_path, monkeypatch)
    shutil.copytree(fixtures_dir / "prepare", tmp_path / "prepare")
    yaml_path = dump_controller(
        tmp_path / "controller.yaml",
        campaign_id="debug",
        matrix=fixtures_dir / "one_link.csv",
        payload={"xrd_loglevel": "Debug"},
    )
    config = load_config(yaml_path)
    result = submit_cell(
        config,
        "T2_CH_CERN",
        "T1_US_FNAL",
        job_id="debug.0",
        out_dir=tmp_path / "job",
        backend=MappingBackend({CERN_LFN: CERN_PFN}),
        cache=PrefixCache(tmp_path / "cache.json"),
        payload=_payload(tmp_path),
        submit=False,
    )
    assert result.spec.xrd_loglevel == "Debug"
    assert result.submit_file is not None
    assert "XRD_LOGLEVEL=Debug" in result.submit_file.read_text(encoding="utf-8")


def test_submit_cell_transfers_proxy_without_yaml_auth_proxy(
    fixtures_dir: Path, tmp_path: Path, monkeypatch: object
) -> None:
    proxy = set_x509_proxy(tmp_path, monkeypatch)
    config = load_config(fixtures_dir / "controller.yaml")
    assert config.auth.proxy is None
    result = submit_cell(
        config,
        "T2_CH_CERN",
        "T1_US_FNAL",
        job_id="proxy.0",
        out_dir=tmp_path / "job",
        backend=MappingBackend({CERN_LFN: CERN_PFN}),
        cache=PrefixCache(tmp_path / "cache.json"),
        payload=_payload(tmp_path),
        submit=False,
    )
    assert result.spec.proxy == proxy
    assert result.submit_file is not None
    items = _items(result.submit_file.read_text(encoding="utf-8"))
    assert items["use_x509userproxy"] == "true"
    assert items["x509userproxy"] == str(proxy)
    assert result.rendered.workload["auth"] == {"mode": "x509"}


def test_submit_cell_errors_if_x509_proxy_missing(
    fixtures_dir: Path, tmp_path: Path, monkeypatch: object
) -> None:
    monkeypatch.delenv("X509_USER_PROXY", raising=False)
    config = load_config(fixtures_dir / "controller.yaml")
    with pytest.raises(SubmitError, match="X509_USER_PROXY"):
        submit_cell(
            config,
            "T2_CH_CERN",
            "T1_US_FNAL",
            job_id="proxy.0",
            out_dir=tmp_path / "job",
            backend=MappingBackend({CERN_LFN: CERN_PFN}),
            cache=PrefixCache(tmp_path / "cache.json"),
            payload=_payload(tmp_path),
            submit=False,
        )


def test_submit_cell_queues_via_backend(
    fixtures_dir: Path, tmp_path: Path, monkeypatch: object
) -> None:
    set_x509_proxy(tmp_path, monkeypatch)
    config = load_config(fixtures_dir / "controller.yaml")
    recorder = RecordingCondor()
    result = submit_cell(
        config,
        "T2_CH_CERN",
        "T1_US_FNAL",
        job_id="live.0",
        out_dir=tmp_path / "job",
        backend=MappingBackend({CERN_LFN: CERN_PFN}),
        cache=PrefixCache(tmp_path / "cache.json"),
        condor=recorder,
        payload=_payload(tmp_path),
        submit=True,
    )
    assert result.result is not None
    assert result.result.cluster_proc == "100.0"
    assert len(recorder.submitted) == 1
    assert recorder.submitted[0].dest == "T1_US_FNAL"
    assert recorder.submitted[0].job_id == "live.0"
    rows = recorder.query("test-6cell", dest="T1_US_FNAL")
    assert len(rows) == 1
    assert rows[0].status == "Idle"


def test_submit_plan_queues_n_per_cell(
    fixtures_dir: Path, tmp_path: Path, monkeypatch: object
) -> None:
    set_x509_proxy(tmp_path, monkeypatch)
    config = load_config(fixtures_dir / "controller.yaml")
    recorder = RecordingCondor()
    jobs = submit_plan(
        config,
        backend=_campaign_backend(),
        cache=PrefixCache(tmp_path / "cache.json"),
        condor=recorder,
        payload=_payload(tmp_path),
        submit=True,
    )
    assert len(jobs) == 6
    dests = {(spec.source, spec.dest) for spec in recorder.submitted}
    assert dests == {
        ("T2_CH_CERN", "T1_US_FNAL"),
        ("T2_CH_CERN", "T1_DE_KIT"),
        ("T2_CH_CERN", "T2_US_UCSD"),
        ("T1_US_FNAL", "T2_CH_CERN"),
        ("T1_US_FNAL", "T1_DE_KIT"),
        ("T1_US_FNAL", "T2_US_UCSD"),
    }
    assert {spec.job_id for spec in recorder.submitted} == {
        f"{src}__{dst}__test-6cell__0" for src, dst in dests
    }
    assert {spec.run_id for spec in recorder.submitted} == {
        f"{src}__{dst}" for src, dst in dests
    }


def test_submit_plan_submits_one_job_per_index(
    tmp_path: Path, monkeypatch: object
) -> None:
    set_x509_proxy(tmp_path, monkeypatch)
    campaign = write_link_campaign(
        tmp_path, n_files=2, file_bytes=122_500_000_000, rate_gbps=0.2
    )
    matrix = tmp_path / "matrix.csv"
    matrix.write_text("source,T1_US_FNAL\nT2_CH_CERN,0.2\n", encoding="utf-8")
    yaml_path = dump_controller(
        tmp_path / "controller.yaml",
        matrix=matrix,
        plan={"target_rate_gbps": 0.1, "read_size_bytes": 1},
    )
    config = load_config(yaml_path)
    backend = MappingBackend(
        lambda rse, lfns: {
            lfn: f"root://eoscms.cern.ch:1094//eos/cms{lfn}" for lfn in lfns
        }
    )
    recorder = RecordingCondor()
    jobs = submit_plan(
        config,
        backend=backend,
        cache=PrefixCache(tmp_path / "cache.json"),
        condor=recorder,
        payload=_payload(tmp_path),
        submit=True,
    )
    assert len(jobs) == 2
    assert [job.spec.job_id for job in jobs] == [
        "T2_CH_CERN__T1_US_FNAL__x__0",
        "T2_CH_CERN__T1_US_FNAL__x__1",
    ]
    assert jobs[0].rendered.files_txt.read_text(encoding="utf-8") == (
        "/eos/cms/store/mc/PREMIX/f0.root\n"
    )
    assert jobs[1].rendered.files_txt.read_text(encoding="utf-8") == (
        "/eos/cms/store/mc/PREMIX/f1.root\n"
    )
    assert jobs[0].rendered.workload["seed"] == 1
    assert jobs[1].rendered.workload["seed"] == 2
    assert jobs[0].rendered.workload["duration"] == "8000s"
    assert jobs[1].rendered.workload["duration"] == "9800s"
    assert jobs[0].submit_file is not None
    assert jobs[0].submit_file == jobs[1].submit_file
    text, row_text = batch_submit_text(
        [job.spec for job in jobs], jobs[0].submit_file.with_suffix(".rows")
    )
    parsed = [_condor_row_fields(line) for line in row_text.splitlines()]
    assert text.splitlines()[-1].startswith("queue ")
    assert "files_$(idx).txt" in text
    assert "files_0.txt" not in text
    assert "files_1.txt" not in text
    assert _items(text)["+MaxWallTimeMins"] == "$(wall)"
    assert parsed[0][5] == "134" and parsed[0][6] == "0"
    assert parsed[1][5] == "164" and parsed[1][6] == "1"
    assert "TCKESTREL_INDEX=$(idx)" in text
    assert "TCKESTREL_WALL_S" not in text
    assert "TCKESTREL_NJOBS" not in text
    assert parsed[1][4] == "T2_CH_CERN__T1_US_FNAL__x__1"
    assert "stamp_proc.py" in text
    assert len(recorder.submitted) == 2
    assert recorder.batch_sizes == [2]
    assert [(job.id, job.job_id) for job in recorder.jobs] == [
        ("100.0", "T2_CH_CERN__T1_US_FNAL__x__0"),
        ("100.1", "T2_CH_CERN__T1_US_FNAL__x__1"),
    ]


def test_max_wall_time_follows_duration_s(
    tmp_path: Path, monkeypatch: object
) -> None:
    set_x509_proxy(tmp_path, monkeypatch)
    write_link_campaign(tmp_path, n_files=2, rate_gbps=0.2)
    matrix = tmp_path / "matrix.csv"
    matrix.write_text("source,T1_US_FNAL\nT2_CH_CERN,0.2\n", encoding="utf-8")
    yaml_path = dump_controller(
        tmp_path / "controller.yaml",
        matrix=matrix,
        plan={"duration_s": 3600, "target_rate_gbps": 0.1, "read_size_bytes": 1},
    )
    config = load_config(yaml_path)
    backend = MappingBackend(
        lambda rse, lfns: {
            lfn: f"root://eoscms.cern.ch:1094//eos/cms{lfn}" for lfn in lfns
        }
    )
    jobs = submit_plan(
        config,
        backend=backend,
        cache=PrefixCache(tmp_path / "cache.json"),
        condor=RecordingCondor(),
        payload=_payload(tmp_path),
        submit=True,
    )
    assert jobs[0].rendered.workload["duration"] == "1h"
    assert jobs[1].rendered.workload["duration"] == "90m"
    assert jobs[0].submit_file is not None
    _text, row_text = batch_submit_text(
        [job.spec for job in jobs], jobs[0].submit_file.with_suffix(".rows")
    )
    parsed = [_condor_row_fields(line) for line in row_text.splitlines()]
    assert parsed[0][5] == "60"
    assert parsed[1][5] == "90"


def test_stamp_proc_sets_seed_and_job_id(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    path = tmp_path / "job.json"
    path.write_text(
        json.dumps(
            {"run_id": "T2_CH_CERN__T1_UK_RAL", "seed": 1, "metrics": {"job_id": "x"}}
        )
        + "\n",
        encoding="utf-8",
    )
    monkeypatch.setenv("TCKESTREL_INDEX", "4")
    stamp(path, int(os.environ["TCKESTREL_INDEX"]))
    doc = json.loads(path.read_text(encoding="utf-8"))
    assert doc["seed"] == 5
    assert doc["metrics"]["job_id"] == "T2_CH_CERN__T1_UK_RAL__4"


def test_stamp_proc_keeps_the_campaign_token(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    path = tmp_path / "job.json"
    path.write_text(
        json.dumps(
            {
                "run_id": "T2_CH_CERN__T1_UK_RAL",
                "seed": 1,
                "metrics": {"job_id": "T2_CH_CERN__T1_UK_RAL__test-6cell__0"},
            }
        )
        + "\n",
        encoding="utf-8",
    )
    monkeypatch.setenv("TCKESTREL_INDEX", "4")
    stamp(path, int(os.environ["TCKESTREL_INDEX"]))
    doc = json.loads(path.read_text(encoding="utf-8"))
    assert doc["metrics"]["job_id"] == "T2_CH_CERN__T1_UK_RAL__test-6cell__4"


def test_stamp_proc_leaves_duration(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    path = tmp_path / "job.json"
    path.write_text(
        json.dumps(
            {
                "run_id": "T2_CH_CERN__T1_US_FNAL",
                "duration": "9800s",
                "seed": 1,
                "metrics": {"job_id": "x"},
            }
        )
        + "\n",
        encoding="utf-8",
    )
    monkeypatch.setenv("TCKESTREL_INDEX", "1")
    stamp(path, int(os.environ["TCKESTREL_INDEX"]))
    doc = json.loads(path.read_text(encoding="utf-8"))
    assert doc["duration"] == "9800s"
    assert doc["seed"] == 2


def test_submit_plan_proxy_failure_does_not_write_jobs(
    tmp_path: Path, monkeypatch: object
) -> None:
    campaign = write_link_campaign(tmp_path, n_files=1, rate_gbps=0.1)
    matrix = tmp_path / "matrix.csv"
    matrix.write_text("source,T1_US_FNAL\nT2_CH_CERN,0.1\n", encoding="utf-8")
    yaml_path = dump_controller(
        tmp_path / "controller.yaml",
        matrix=matrix,
        plan={"read_size_bytes": 1},
    )
    config = load_config(yaml_path)
    backend = MappingBackend(
        lambda rse, lfns: {
            lfn: f"root://eoscms.cern.ch:1094//eos/cms{lfn}" for lfn in lfns
        }
    )
    monkeypatch.delenv("X509_USER_PROXY", raising=False)
    with pytest.raises(SubmitError, match="X509_USER_PROXY"):
        submit_plan(
            config,
            backend=backend,
            cache=PrefixCache(tmp_path / "cache.json"),
            payload=_payload(tmp_path),
            submit=True,
        )

    set_x509_proxy(tmp_path, monkeypatch)

    class BoomCondor:
        def submit_many(self, specs: list[JobSpec]) -> None:
            raise CondorError("schedd down")

    with pytest.raises(CondorError, match="schedd down"):
        submit_plan(
            config,
            backend=backend,
            cache=PrefixCache(tmp_path / "cache.json"),
            condor=BoomCondor(),
            payload=_payload(tmp_path),
            submit=True,
        )


def test_submit_downloads_the_binary_before_condor(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    set_x509_proxy(tmp_path, monkeypatch)
    matrix = tmp_path / "matrix.csv"
    matrix.write_text("source,T1_US_FNAL\nT2_CH_CERN,0.1\n", encoding="utf-8")
    write_link_campaign(tmp_path, n_files=1, rate_gbps=0.1)
    config = load_config(
        dump_controller(
            tmp_path / "controller.yaml",
            matrix=matrix,
            plan={"read_size_bytes": 1},
            payload={"xrdhover_version": "0.6.1"},
        )
    )
    order: list[str] = []

    def download(url: str, dest: Path) -> None:
        order.append("download")
        dest.parent.mkdir(parents=True, exist_ok=True)
        payload_dir = dest.parent / "pkg" / "bin"
        payload_dir.mkdir(parents=True)
        binary = payload_dir / "xrdhover"
        binary.write_bytes(b"fetched-binary")
        binary.chmod(0o755)
        with tarfile.open(dest, "w:gz") as archive:
            archive.add(binary, arcname="xrdhover-0.6.1-linux-amd64/bin/xrdhover")

    real = submit.ensure_payload

    def wrapped(config_arg: object, arch: str | None = None) -> Payload:
        found = real(config_arg, arch, download=download, resolve=lambda requested: "0.6.1")
        order.append("fetched")
        return found

    monkeypatch.setattr(submit, "ensure_payload", wrapped)
    recorder = RecordingCondor()

    def record(specs: list[JobSpec]):
        order.append("submit")
        assert len(specs) == 1
        spec = specs[0]
        assert spec.payload is not None
        assert spec.payload.read_bytes() == b"fetched-binary"
        assert tmp_path.resolve() in spec.payload.resolve().parents
        return RecordingCondor.submit_many(recorder, specs)

    recorder.submit_many = record  # type: ignore[method-assign]
    submit_cell(
        config,
        "T2_CH_CERN",
        "T1_US_FNAL",
        job_id="fetch.0",
        backend=MappingBackend(
            {"/store/mc/PREMIX/f0.root": "root://eoscms.cern.ch:1094//eos/cms/store/mc/PREMIX/f0.root"}
        ),
        cache=PrefixCache(tmp_path / "cache.json"),
        condor=recorder,
        submit=True,
    )
    assert order == ["download", "fetched", "submit"]


def test_submit_copies_an_outside_binary_under_the_home(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    set_x509_proxy(tmp_path, monkeypatch)
    matrix = tmp_path / "matrix.csv"
    matrix.write_text("source,T1_US_FNAL\nT2_CH_CERN,0.1\n", encoding="utf-8")
    write_link_campaign(tmp_path, n_files=1, rate_gbps=0.1)
    config = load_config(
        dump_controller(
            tmp_path / "controller.yaml",
            matrix=matrix,
            plan={"read_size_bytes": 1},
        )
    )
    outside = tmp_path.parent / f"outside-{tmp_path.name}" / "xrdhover"
    outside.parent.mkdir()
    outside.write_bytes(b"outside-binary")
    outside.chmod(0o755)
    recorder = RecordingCondor()
    result = submit_cell(
        config,
        "T2_CH_CERN",
        "T1_US_FNAL",
        job_id="stage.0",
        backend=MappingBackend(
            {"/store/mc/PREMIX/f0.root": "root://eoscms.cern.ch:1094//eos/cms/store/mc/PREMIX/f0.root"}
        ),
        cache=PrefixCache(tmp_path / "cache.json"),
        condor=recorder,
        payload=Payload(path=outside, version="0.6.1", arch="linux-amd64", fetched=False),
        submit=True,
    )
    staged = result.spec.payload
    assert staged is not None
    assert staged.resolve() != outside.resolve()
    assert tmp_path.resolve() in staged.resolve().parents
    assert staged.read_bytes() == b"outside-binary"
    assert result.submit_file is not None
    text, _rows = batch_submit_text(
        [result.spec], result.submit_file.with_suffix(".rows")
    )
    assert str(outside) not in text
    assert str(staged) in text
    assert len(recorder.submitted) == 1


def test_submit_does_not_call_condor_when_the_binary_cannot_be_read(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    if os.geteuid() == 0:
        pytest.skip("root can read a mode 000 file")
    set_x509_proxy(tmp_path, monkeypatch)
    matrix = tmp_path / "matrix.csv"
    matrix.write_text("source,T1_US_FNAL\nT2_CH_CERN,0.1\n", encoding="utf-8")
    write_link_campaign(tmp_path, n_files=1, rate_gbps=0.1)
    config = load_config(
        dump_controller(
            tmp_path / "controller.yaml",
            matrix=matrix,
            plan={"read_size_bytes": 1},
        )
    )
    binary = tmp_path / "vendor" / "xrdhover" / "0.6.1" / "linux-amd64" / "xrdhover"
    binary.parent.mkdir(parents=True)
    binary.write_bytes(b"hidden")
    binary.chmod(0)
    recorder = RecordingCondor()
    with pytest.raises(submit.PayloadError, match="campaign home"):
        submit_cell(
            config,
            "T2_CH_CERN",
            "T1_US_FNAL",
            job_id="hidden.0",
            backend=MappingBackend(
                {"/store/mc/PREMIX/f0.root": "root://eoscms.cern.ch:1094//eos/cms/store/mc/PREMIX/f0.root"}
            ),
            cache=PrefixCache(tmp_path / "cache.json"),
            condor=recorder,
            payload=Payload(path=binary, version="0.6.1", arch="linux-amd64", fetched=False),
            submit=True,
        )
    assert recorder.submitted == []


def test_submit_plan_fetches_payload_once(
    fixtures_dir: Path, tmp_path: Path, monkeypatch: object
) -> None:
    set_x509_proxy(tmp_path, monkeypatch)
    calls = {"n": 0}

    def _once(config: object, arch: str | None = None) -> Payload:
        calls["n"] += 1
        return _payload(tmp_path)

    monkeypatch.setattr("tckestrel.submit.ensure_payload", _once)
    submit_plan(
        load_config(fixtures_dir / "controller.yaml"),
        backend=_campaign_backend(),
        cache=PrefixCache(tmp_path / "cache.json"),
        condor=RecordingCondor(),
        submit=True,
    )
    assert calls["n"] == 1


def test_recording_query_and_remove() -> None:
    condor = RecordingCondor()
    condor.submit_many(
        [
            JobSpec(
                executable=Path("/bin/xrdhover"),
                job_dir=Path("/tmp"),
                dest="T1_US_FNAL",
                campaign_id="camp",
                source="T2_CH_CERN",
                run_id="camp/T2_CH_CERN__T1_US_FNAL",
                job_id="a",
                rate_gbps=0.1,
            )
        ]
    )
    condor.submit_many(
        [
            JobSpec(
                executable=Path("/bin/xrdhover"),
                job_dir=Path("/tmp"),
                dest="T1_DE_KIT",
                campaign_id="camp",
                source="T2_CH_CERN",
                run_id="camp/T2_CH_CERN__T1_DE_KIT",
                job_id="b",
                rate_gbps=0.1,
            )
        ]
    )
    condor.submit_many(
        [
            JobSpec(
                executable=Path("/bin/xrdhover"),
                job_dir=Path("/tmp"),
                dest="T1_US_FNAL",
                campaign_id="other",
                source="T2_CH_CERN",
                run_id="other/T2_CH_CERN__T1_US_FNAL",
                job_id="c",
                rate_gbps=0.1,
            )
        ]
    )
    assert len(condor.query("camp")) == 2
    assert len(condor.query("camp", dest="T1_US_FNAL")) == 1
    removed = condor.remove("camp", dest="T1_US_FNAL")
    assert removed == 1
    assert [job.job_id for job in condor.query("camp")] == ["b"]
    assert condor.query("other")[0].job_id == "c"
    assert condor.removed == [
        'TckestrelCampaign == "camp" && TckestrelDest == "T1_US_FNAL"'
    ]
    assert condor.remove("camp") == 1
    assert condor.query("camp") == []


def test_submit_logs_pool_and_name(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    import logging
    import shlex
    from subprocess import CompletedProcess

    from tckestrel.backends.condor import LiveCondor

    job = tmp_path / "job"
    job.mkdir()

    def fake(cmd: list[str]) -> CompletedProcess[str]:
        return CompletedProcess(cmd, 0, "1 job(s) submitted to cluster 10.\n", "")

    monkeypatch.setattr("tckestrel.backends.condor._run_condor", fake)
    condor = LiveCondor(pool="collector.example.org", schedd="schedd@submit.example.org")
    spec = JobSpec(
        executable=job / "run_xrdhover.sh",
        job_dir=job,
        dest="T1_US_FNAL",
        campaign_id="cern-fnal",
        source="T2_CH_CERN",
        run_id="cern-fnal/T2_CH_CERN__T1_US_FNAL",
        job_id="cern-fnal/T2_CH_CERN__T1_US_FNAL__0",
        rate_gbps=0.1,
        max_wall_time_mins=134,
    )
    sub = batch_paths(spec)[0]
    with caplog.at_level(logging.INFO, logger="tckestrel.backends.condor"):
        assert condor.submit_many([spec])[0].id == "10.0"
    assert (
        "condor_submit -pool collector.example.org -name schedd@submit.example.org "
        + shlex.quote(str(sub))
    ) in caplog.text


def test_live_remove_of_an_empty_queue_returns_zero(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    import logging
    from subprocess import CompletedProcess

    from tckestrel.backends.condor import LiveCondor

    calls: list[list[str]] = []

    def fake(cmd: list[str]) -> CompletedProcess[str]:
        calls.append(cmd)
        if cmd[0] == "condor_q":
            return CompletedProcess(cmd, 0, "", "")
        return CompletedProcess(
            cmd,
            1,
            "",
            'Couldn\'t find/remove all jobs matching constraint (TckestrelCampaign == "cern-fnal")',
        )

    monkeypatch.setattr("tckestrel.backends.condor._run_condor", fake)
    condor = LiveCondor(pool="collector.example.org", schedd="schedd@submit.example.org")
    with caplog.at_level(logging.INFO, logger="tckestrel.backends.condor"):
        assert condor.remove("cern-fnal") == 0
    assert [cmd[0] for cmd in calls] == ["condor_rm", "condor_q"]
    assert 'TckestrelCampaign == "cern-fnal"' in calls[1]
    assert (
        "condor_rm -pool collector.example.org -name schedd@submit.example.org "
        "-constraint"
    ) in caplog.text
    assert 'TckestrelCampaign == "cern-fnal"' in caplog.text


def test_live_remove_still_raises_when_the_diagnostic_leaves_a_job(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from subprocess import CompletedProcess

    from tckestrel.backends.condor import LiveCondor

    def fake(cmd: list[str]) -> CompletedProcess[str]:
        if cmd[0] == "condor_q":
            return CompletedProcess(cmd, 0, "10721245\n", "")
        return CompletedProcess(
            cmd,
            1,
            "",
            "Action failed\nCouldn't find/remove all jobs matching constraint",
        )

    monkeypatch.setattr("tckestrel.backends.condor._run_condor", fake)
    condor = LiveCondor(pool="collector.example.org", schedd="schedd@submit.example.org")
    with pytest.raises(CondorError, match="Couldn't find/remove all jobs"):
        condor.remove("cern-fnal")


def test_live_remove_still_raises_when_the_confirmation_query_fails(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from subprocess import CompletedProcess

    from tckestrel.backends.condor import LiveCondor

    def fake(cmd: list[str]) -> CompletedProcess[str]:
        if cmd[0] == "condor_q":
            return CompletedProcess(cmd, 1, "", "Can't find address of schedd")
        return CompletedProcess(
            cmd,
            1,
            "",
            "Couldn't find/remove all jobs matching constraint",
        )

    monkeypatch.setattr("tckestrel.backends.condor._run_condor", fake)
    condor = LiveCondor(pool="collector.example.org", schedd="schedd@submit.example.org")
    with pytest.raises(CondorError, match="condor_q failed"):
        condor.remove("cern-fnal")


def test_live_remove_with_a_marked_line_stays_an_error(monkeypatch: pytest.MonkeyPatch) -> None:
    from subprocess import CompletedProcess

    from tckestrel.backends.condor import LiveCondor

    calls: list[str] = []

    def fake(cmd: list[str]) -> CompletedProcess[str]:
        calls.append(cmd[0])
        return CompletedProcess(
            cmd,
            1,
            "Job 10721245.0 marked for removal\n",
            "Couldn't find/remove all jobs matching constraint",
        )

    monkeypatch.setattr("tckestrel.backends.condor._run_condor", fake)
    condor = LiveCondor(pool="collector.example.org", schedd="schedd@submit.example.org")
    with pytest.raises(CondorError, match="Couldn't find/remove all jobs"):
        condor.remove("cern-fnal")
    assert calls == ["condor_rm"]


def _pair(tmp_path: Path) -> list[JobSpec]:
    event_log = tmp_path / "run" / "condor.log"
    first_dir = tmp_path / "jobs" / "0" / "10"
    second_dir = tmp_path / "jobs" / "1" / "11"
    first = replace(
        _spec(tmp_path),
        job_dir=first_dir,
        executable=first_dir / "run_xrdhover.sh",
        event_log=event_log,
        max_wall_time_mins=134,
        proc_index=0,
        job_id="slot-0",
    )
    second = replace(
        first,
        job_dir=second_dir,
        executable=second_dir / "run_xrdhover.sh",
        dest="T1_DE_KIT",
        proc_index=1,
        max_wall_time_mins=164,
        job_id="slot-1",
    )
    return [first, second]


def test_submit_many_assigns_procs_in_row_order(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from subprocess import CompletedProcess

    from tckestrel.backends.condor import LiveCondor

    calls: list[list[str]] = []

    def fake(cmd: list[str]) -> CompletedProcess[str]:
        calls.append(cmd)
        return CompletedProcess(
            cmd,
            0,
            "Submitting job(s)......\n2 job(s) submitted to cluster 10.\n",
            "",
        )

    monkeypatch.setattr("tckestrel.backends.condor._run_condor", fake)
    condor = LiveCondor(pool="collector.example.org", schedd="schedd@submit.example.org")
    results = condor.submit_many(_pair(tmp_path))
    assert [item.id for item in results] == ["10.0", "10.1"]
    assert calls[0][0] == "condor_submit"
    sub = Path(calls[0][-1])
    assert sub == batch_paths(_pair(tmp_path)[0])[0]
    assert sub.is_file()
    rows = sub.with_suffix(".rows")
    assert rows.is_file()
    assert "queue" in sub.read_text(encoding="utf-8")
    assert str(tmp_path / "jobs" / "1" / "11") in rows.read_text(encoding="utf-8")


def test_submit_many_rejects_two_cluster_lines(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from subprocess import CompletedProcess

    from tckestrel.backends.condor import LiveCondor

    def fake(cmd: list[str]) -> CompletedProcess[str]:
        return CompletedProcess(
            cmd,
            0,
            "2 job(s) submitted to cluster 10.\n2 job(s) submitted to cluster 11.\n",
            "",
        )

    monkeypatch.setattr("tckestrel.backends.condor._run_condor", fake)
    condor = LiveCondor()
    with pytest.raises(CondorError, match="one cluster"):
        condor.submit_many(_pair(tmp_path))


def test_submit_many_rejects_a_count_other_than_the_row_count(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from subprocess import CompletedProcess

    from tckestrel.backends.condor import LiveCondor

    def fake(cmd: list[str]) -> CompletedProcess[str]:
        return CompletedProcess(cmd, 0, "1 job(s) submitted to cluster 10.\n", "")

    monkeypatch.setattr("tckestrel.backends.condor._run_condor", fake)
    condor = LiveCondor()
    with pytest.raises(CondorError, match="1 jobs"):
        condor.submit_many(_pair(tmp_path))


def test_live_remove_still_raises_on_a_real_failure(monkeypatch: pytest.MonkeyPatch) -> None:
    from subprocess import CompletedProcess

    from tckestrel.backends.condor import LiveCondor

    def fake(cmd: list[str]) -> CompletedProcess[str]:
        return CompletedProcess(cmd, 1, "", "Can't find address of schedd")

    monkeypatch.setattr("tckestrel.backends.condor._run_condor", fake)
    condor = LiveCondor(pool="collector.example.org", schedd="schedd@submit.example.org")
    with pytest.raises(CondorError, match="Can't find address of schedd"):
        condor.remove("cern-fnal")
