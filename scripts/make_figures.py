#!/usr/bin/env python3
"""Generate every figure used by the report.

Graphviz draws the package, class, architecture, deployment and plan diagrams; matplotlib draws
the use case diagram, the sequence diagrams and the Gantt chart. The script
writes PNG files into docs/figures/ and is deterministic, so the figures can be
rebuilt from the repository at any time.

    python scripts/make_figures.py
"""

from __future__ import annotations

import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
FIGURES = ROOT / "docs" / "figures"

DIAGRAMS: dict[str, str] = {}

DIAGRAMS["process-model"] = """
digraph G {
  rankdir=LR; splines=true; nodesep=0.35; ranksep=0.5;
  node [shape=box, style="rounded,filled", fillcolor="#eef3f9", color="#3b6ea5", fontname="Helvetica", fontsize=11];
  edge [color="#3b6ea5", fontname="Helvetica", fontsize=9];
  req [label="Requirements\\n(assignment brief)"];
  plan [label="Plan\\nincrement"];
  design [label="Design"];
  build [label="Build"];
  test [label="Test\\n(smoke + manual)"];
  review [label="Working\\nincrement"];
  req -> plan -> design -> build -> test -> review;
  review -> plan [label="next increment", style=dashed, constraint=false];
}
"""

DIAGRAMS["package-diagram"] = r"""
digraph G {
  // Folders and files as they are in the repository. An arrow means "imports or starts".
  rankdir=TB; nodesep=0.45; ranksep=0.5;
  node [shape=folder, fontname="Helvetica", fontsize=11, style="filled", fillcolor="#eef3f9", color="#3b6ea5"];
  edge [color="#3b6ea5", arrowhead=vee, fontname="Helvetica", fontsize=9];
  subgraph cluster_app {
    label="cloudspark/"; labeljust=l; fontname="Helvetica"; fontsize=11; color="#3b6ea5"; style=rounded;
    web [label="web\napp.py, templates/, static/"];
    run [label="runner\nrunner.py"];
    jobs [label="jobs/\nrun_job, common, profiling, prep,\nsupervised, kmeans, fpgrowth, timeagg"];
    core [label="core\nconfig, validate, storage, db, spark_session"];
  }
  scripts [label="scripts/\nprepare_dataset, run_pipeline,\nmake_figures, build_report"];
  bench [label="bench/\nrun_bench, make_input, analyze (not run)\nfill_report (used for the 4.3 table)", style="filled,dashed", fillcolor="#f4f4f4", color="#8a8a8a", fontcolor="#555555"];
  deploy [label="deployment files\nDockerfile, docker-compose.yml, cloud_demo.sh,\ncloud_run.py, start_cluster.sh (not run)", style="filled,dashed", fillcolor="#f4f4f4", color="#8a8a8a", fontcolor="#555555"];
  web -> run; web -> core; web -> jobs [label=" job names,\n operation list"];
  run -> jobs [label=" spark-submit", style=dashed]; run -> core; jobs -> core;
  scripts -> run; scripts -> core;
  bench -> run [color="#8a8a8a"]; bench -> core [color="#8a8a8a"]; bench -> jobs [color="#8a8a8a"];
  deploy -> web [color="#8a8a8a", label=" starts"]; deploy -> bench [color="#8a8a8a", label=" starts"];
}
"""

DIAGRAMS["class-diagram"] = r"""
digraph G {
  // Names are the ones used in the code. Tables and modules carry a stereotype because they are not Python classes.
  rankdir=TB; nodesep=0.35; ranksep=0.55;
  node [shape=record, fontname="Helvetica", fontsize=10, style="filled", fillcolor="#eef3f9", color="#3b6ea5"];
  edge [color="#3b6ea5", arrowhead=vee, fontname="Helvetica", fontsize=9, labeldistance=1.8];
  App [label="{\<\<module\>\>\napp.py|+create_app(settings) : Flask\l}"];
  Validate [label="{\<\<module\>\>\nvalidate.py|SUPPORTED : dict\l|+detect_format(filename)\l+validate(path, filename, max_mb)\l}"];
  Runner [label="{JobRunner|settings : Settings\lstorage : Storage\ldb : Database\lspark_submit : str\l|+submit(job_type, dataset_id, params, created_by)\l+wait(job_id, timeout)\l}"];
  Settings [label="{\<\<dataclass\>\>\nSettings|storage_backend : str\lspark_master : str\lmax_concurrent_jobs : int\l|+ensure_dirs()\l}"];
  Database [label="{Database|path : str\l|+add_dataset()\l+update_dataset()\l+add_job()\l+update_job()\l+add_event()\l+list_jobs()\l}"];
  Storage [label="{\<\<interface\>\>\nStorage|backend : str\l|+save_file(local_path, key)\l+fetch_to(key, dest)\l+list_keys(prefix)\l+spark_uri(key)\l+key_from_uri(uri)\l}"];
  Local [label="{LocalStorage|root : Path\l}"];
  S3 [label="{S3Storage\n(written, not run)|bucket : str\lprefix : str\l}", style="filled,dashed", fillcolor="#f4f4f4", color="#8a8a8a", fontcolor="#555555"];
  Datasets [label="{\<\<SQLite table\>\>\ndatasets|id, name, fmt\lstorage_key, rows, cols\lstage, parent_id\l}"];
  Jobs [label="{\<\<SQLite table\>\>\njobs|id, dataset_id, job_type\lparams, state, error\lstarted_at, finished_at\lmetrics, log_path\l}"];
  Events [label="{\<\<SQLite table\>\>\njob_events|job_id, ts\lstate, message\l}"];
  RunJob [label="{\<\<module\>\>\njobs/run_job.py|JOB_MODULES : dict\l|+main(argv)\l}"];
  Ctx [label="{\<\<dataclass\>\>\nJobContext|spark : SparkSession\linput_uri, output_uri : str\lparams, timings : dict\l|+mark(name, started)\l}"];
  Task [label="{\<\<six modules\>\>\nprofiling, prep, supervised,\nkmeans, fpgrowth, timeagg|+run(ctx) : dict\l}"];
  App -> Validate [label=" calls", style=dashed]; App -> Runner [label=" creates"]; App -> Database [label=" creates"];
  Runner -> Settings; Runner -> Storage; Runner -> Database;
  Runner -> RunJob [label=" spark-submit", style=dashed];
  RunJob -> Ctx [label=" creates", style=dashed]; RunJob -> Task [label=" calls run", style=dashed];
  Storage -> Local [dir=back, arrowtail=empty]; Storage -> S3 [dir=back, arrowtail=empty, color="#8a8a8a", style=dashed];
  Database -> Datasets [label=" stores"]; Database -> Jobs [label=" stores"]; Database -> Events [label=" stores"];
}
"""

DIAGRAMS["architecture"] = r"""
digraph G {
  // Data flow of the runs in the report: one machine, local storage, Spark local[2].
  rankdir=LR; nodesep=0.35; ranksep=0.65;
  node [shape=box, fontname="Helvetica", fontsize=12, style="rounded,filled", fillcolor="#eef3f9", color="#3b6ea5"];
  edge [fontname="Helvetica", fontsize=11, color="#333333"];
  browser [label="Browser"];
  flask [label="Flask application\napp.py + validate.py"];
  runner [label="JobRunner\nworker thread"];
  db [label="SQLite registry\ndata/cloudspark.db", shape=cylinder];
  spark [label="spark-submit run_job.py\nmaster local[2]"];
  store [label="Local storage\ndata/store", shape=cylinder];
  logs [label="Log and result JSON\ndata/logs", shape=cylinder];
  browser -> flask [label="HTTP", dir=both];
  flask -> runner [label="submit"];
  flask -> store [label="uploaded file"];
  flask -> db [label="datasets"];
  runner -> db [label="job state"];
  runner -> spark [label="starts process"];
  spark -> store [label="reads dataset,\nwrites Parquet", dir=both];
  spark -> logs [label="writes"];
  logs -> runner [label="metrics, errors", constraint=false];
}
"""

DIAGRAMS["wbs"] = r"""
digraph G {
  rankdir=LR; nodesep=0.2; ranksep=0.55;
  node [shape=box, fontname="Helvetica", fontsize=10, style="filled", fillcolor="#eef3f9", color="#3b6ea5"];
  edge [color="#3b6ea5"];
  p0 [label="CloudSpark"];
  p1 [label="1 Requirements analysis"]; p2 [label="2 Upload, validation, profiling"];
  p3 [label="3 Storage and job execution"]; p4 [label="4 Data preparation"];
  p5 [label="5 Four Spark analytics tasks"]; p6 [label="6 Interface and result views"];
  p7 [label="7 Cluster configuration files"]; p8 [label="8 Performance study"];
  p9 [label="9 Testing, documentation, report"];
  p0 -> {p1 p2 p3 p4 p5 p6 p7 p8 p9};
}
"""

DIAGRAMS["network"] = """
digraph G {
  rankdir=LR; nodesep=0.3; ranksep=0.65;
  node [shape=circle, fontname="Helvetica", fontsize=9, style="filled", fillcolor="#eef3f9", color="#3b6ea5", width=0.8];
  edge [color="#333333", arrowhead=vee];
  n1 [label="1\\nrequirements"];
  n2 [label="2\\nupload"];
  n3 [label="3\\nstorage +\\nexecution"];
  n4 [label="4\\npreparation"];
  n5 [label="5\\nfour Spark\\ntasks"];
  n6 [label="6\\ninterface"];
  n7 [label="7\\ncluster"];
  n8 [label="8\\nbenchmark"];
  n9 [label="9\\ntesting +\\nreport"];
  n1 -> n2 -> n3 -> n4 -> n5;
  n3 -> n7;
  n2 -> n6; n5 -> n6;
  n5 -> n8; n7 -> n8;
  n6 -> n9; n8 -> n9;
}
"""

DIAGRAMS["deployment"] = r"""
digraph G {
  // Solid blue: ran for the report. Dashed grey: files are in the repository, never run.
  rankdir=LR; nodesep=0.28; ranksep=0.55; compound=true;
  fontname="Helvetica"; labeljust=l;
  node [shape=box3d, fontname="Helvetica", fontsize=11, style="filled", fillcolor="#eef3f9", color="#3b6ea5"];
  edge [fontname="Helvetica", fontsize=10, color="#333333"];
  subgraph cluster_local {
    label="RAN: one machine, local storage (task results and screenshots)"; fontsize=12; color="#3b6ea5"; penwidth=1.6;
    lb [label="Browser", shape=component];
    lf [label="Flask process\nport 8000"];
    ls [label="Spark process\nPySpark 3.5.7, local[2]"];
    ld [label="data/store, data/logs,\ndocs/results, cloudspark.db", shape=cylinder];
    lp [label="run_pipeline.py\n(full-dataset runs, 3.4)", shape=component];
    lb -> lf [label="HTTP"]; lf -> ls [label="spark-submit"]; ls -> ld; lf -> ld; lp -> ls [label="spark-submit"];
  }
  subgraph cluster_colab {
    label="RAN: Google Colab (synthetic benchmark only, 4.3)"; fontsize=12; color="#3b6ea5"; penwidth=1.6;
    cn [label="colab_benchmark.ipynb\n(no CloudSpark code)", shape=component];
    cs [label="Spark 4.2.1\nlocal[*]"];
    cr [label="runs_colab.csv", shape=note];
    cn -> cs; cs -> cr;
  }
  subgraph cluster_compose {
    label="NOT RUN: docker-compose.yml on one VM or Codespace"; fontsize=12; color="#8a8a8a"; style=dashed; fontcolor="#555555";
    node [style="filled,dashed", fillcolor="#f4f4f4", color="#8a8a8a", fontcolor="#555555"];
    edge [style=dashed, color="#8a8a8a", fontcolor="#555555"];
    da [label="app\nFlask + Spark driver"];
    dm [label="spark-master\nport 7077"];
    dw [label="spark-worker x N\n1 core each, default 2"];
    ds [label="minio\nS3 API, port 9000", shape=cylinder];
    da -> dm [label="spark-submit"]; dm -> dw; dw -> ds [label="s3a://"]; da -> ds [label="boto3, s3a://", constraint=false];
  }
}
"""


def render_diagrams() -> list[Path]:
    written = []
    FIGURES.mkdir(parents=True, exist_ok=True)
    for name, source in DIAGRAMS.items():
        dot_path = FIGURES / f"{name}.dot"
        png_path = FIGURES / f"{name}.png"
        dot_path.write_text(source, encoding="utf-8")
        subprocess.run(["dot", "-Tpng", "-Gdpi=150", str(dot_path), "-o", str(png_path)], check=True)
        written.append(png_path)
    return written


# UML sequence diagrams: (participants, messages). A message is (from, to, text, kind),
# kind being "call", "return" or "async".
SEQUENCES = {
    "sequence-upload": (
        ["User", "app.py\n(Flask)", "validate.py", "Database\n(SQLite)", "LocalStorage\n(data/store)", "JobRunner"],
        [
            (0, 1, "POST /datasets/upload", "call"),
            (1, 1, "check extension", "call"),
            (1, 2, "validate(path, name, max)", "call"),
            (2, 2, "check every CSV record", "call"),
            (2, 1, "info  [or ValidationError]", "return"),
            (1, 3, 'add_dataset(key="pending")', "call"),
            (1, 4, "save_file(path, key)", "call"),
            (4, 1, "size", "return"),
            (1, 3, "update_dataset(key, size)", "call"),
            (1, 5, 'submit("profile", id)', "call"),
            (5, 3, "add_job(): queued", "call"),
            (5, 1, "job", "return"),
            (1, 0, "dataset page  [or error]", "return"),
        ],
    ),
    "sequence-job": (
        ["User", "app.py\n(Flask)", "JobRunner", "Database\n(SQLite)", "run_job.py\n(Spark local[2])", "LocalStorage\n(data/store)"],
        [
            (0, 1, "POST /datasets/<id>/jobs", "call"),
            (1, 2, "submit(type, id, params)", "call"),
            (2, 3, "add_job(): queued", "call"),
            (2, 1, "job", "return"),
            (1, 0, "redirect to job page", "return"),
            (2, 3, "update_job(): running", "call"),
            (2, 4, "spark-submit", "async"),
            (4, 5, "read dataset", "call"),
            (4, 5, "write Parquet output", "call"),
            (4, 2, "exit code", "return"),
            (2, 2, "read result JSON in data/logs", "call"),
            (2, 3, "update_job(): final state", "call"),
            (0, 1, "reload job page", "call"),
            (1, 3, "get_job(), job_events()", "call"),
            (1, 0, "state, results, links", "return"),
        ],
    ),
}


def _pyplot():
    import matplotlib

    matplotlib.use("Agg")
    import matplotlib.pyplot as plt

    return plt


def render_sequences() -> list[Path]:
    plt = _pyplot()
    written = []
    for name, (people, messages) in SEQUENCES.items():
        gap, step = 2.0, 0.42
        bottom = -(len(messages) + 1) * step
        figure, axis = plt.subplots(figsize=(9.6, 1.0 + (len(messages) + 1) * 0.34))
        for index, person in enumerate(people):
            x = index * gap
            axis.plot([x, x], [0, bottom], linestyle="--", color="#8a9bb0", linewidth=1, zorder=1)
            axis.text(x, 0.3, person, ha="center", va="center", fontsize=9.5,
                      bbox={"boxstyle": "square,pad=0.35", "facecolor": "#eef3f9", "edgecolor": "#3b6ea5"})
        for index in range(1, len(people)):  # activation bars
            rows = [n for n, m in enumerate(messages) if index in m[:2]]
            top, end = -(rows[0] + 1) * step, -(rows[-1] + 1) * step
            axis.add_patch(plt.Rectangle((index * gap - 0.05, end - 0.08), 0.1, top - end + 0.16,
                                         facecolor="white", edgecolor="#3b6ea5", linewidth=1, zorder=2))
        for row, (start, end, text, kind) in enumerate(messages):
            y = -(row + 1) * step
            line = "--" if kind == "return" else "-"
            head = "-|>" if kind == "call" else "->"
            if start == end:
                x = start * gap + 0.05
                axis.plot([x, x + 0.35, x + 0.35], [y + 0.1, y + 0.1, y - 0.1], color="#333333", linewidth=1)
                axis.annotate("", (x, y - 0.1), (x + 0.35, y - 0.1),
                              arrowprops={"arrowstyle": head, "color": "#333333", "shrinkA": 0, "shrinkB": 0})
                axis.text(x + 0.42, y, f"{row + 1}: {text}", fontsize=8, va="center")
                continue
            side = 0.05 if end > start else -0.05
            axis.annotate("", (end * gap - side, y), (start * gap + side, y), zorder=3,
                          arrowprops={"arrowstyle": head, "color": "#333333", "linestyle": line,
                                      "shrinkA": 0, "shrinkB": 0})
            # the label sits next to the sender, over the first gap the arrow crosses
            middle = start * gap + (gap / 2 if end > start else -gap / 2)
            axis.text(middle, y + 0.05, f"{row + 1}: {text}", fontsize=8, ha="center", va="bottom", zorder=4,
                      bbox={"facecolor": "white", "edgecolor": "none", "pad": 0.4})
        axis.set_xlim(-0.9, (len(people) - 1) * gap + 0.9)
        axis.set_ylim(bottom - 0.05, 0.65)
        axis.axis("off")
        path = FIGURES / f"{name}.png"
        figure.savefig(path, dpi=190, bbox_inches="tight", pad_inches=0.05)
        plt.close(figure)
        written.append(path)
    return written


def render_use_case() -> Path:
    plt = _pyplot()
    from matplotlib.patches import Ellipse, FancyBboxPatch

    figure, axis = plt.subplots(figsize=(7.4, 5.0))
    axis.add_patch(FancyBboxPatch((2.0, 0.1), 7.0, 6.3, boxstyle="round,pad=0.05",
                                  facecolor="white", edgecolor="#3b6ea5"))
    axis.text(5.5, 6.12, "CloudSpark", ha="center", fontsize=11, weight="bold")
    cases = ["Upload dataset\n(CSV / JSON / Parquet)", "Prepare data\n(clean, transform)", "Submit analytics job",
             "Monitor job status\nand history", "View results", "Download outputs"]
    heights = [5.4, 4.4, 3.4, 2.45, 1.5, 0.6]

    def oval(x, y, text):
        axis.add_patch(Ellipse((x, y), 2.5, 0.72, facecolor="#eef3f9", edgecolor="#3b6ea5"))
        axis.text(x, y, text, ha="center", va="center", fontsize=8.5)

    axis.add_patch(Ellipse((0.6, 3.75), 0.34, 0.36, facecolor="white", edgecolor="#333333"))
    for xs, ys in (([0.6, 0.6], [3.57, 2.95]), ([0.3, 0.9], [3.35, 3.35]),
                   ([0.6, 0.35], [2.95, 2.5]), ([0.6, 0.85], [2.95, 2.5])):
        axis.plot(xs, ys, color="#333333", linewidth=1.3)
    axis.text(0.6, 2.25, "User", ha="center", fontsize=10)
    for y, text in zip(heights, cases):
        axis.plot([1.0, 2.5], [3.2, y], color="#555555", linewidth=1)
        oval(3.75, y, text)
    oval(7.55, 5.4, "Validate file")
    oval(7.55, 4.4, "Profile dataset")

    def dashed(start, end, label, dy=0.08):
        axis.annotate("", end, start, arrowprops={"arrowstyle": "->", "linestyle": "--", "color": "#555555",
                                                  "shrinkA": 0, "shrinkB": 0})
        axis.text((start[0] + end[0]) / 2, (start[1] + end[1]) / 2 + dy, label, ha="center", fontsize=8)

    dashed((5.0, 5.4), (6.3, 5.4), "«include»")
    dashed((4.75, 5.18), (6.45, 4.58), "«include»", -0.28)
    axis.set_xlim(0, 9.2)
    axis.set_ylim(0, 6.5)
    axis.axis("off")
    path = FIGURES / "use-case.png"
    figure.savefig(path, dpi=180, bbox_inches="tight", pad_inches=0.05)
    plt.close(figure)
    return path


def render_gantt() -> Path:
    import matplotlib

    matplotlib.use("Agg")
    import matplotlib.pyplot as plt

    tasks = [
        ("1 Requirements analysis", 0, 2),
        ("2 Upload, validation, profiling", 2, 2),
        ("3 Storage and job execution", 4, 2),
        ("4 Data preparation", 6, 1),
        ("5 Four Spark analytics tasks", 7, 3),
        ("6 Interface completion", 10, 2),
        ("7 Cluster configuration", 10, 1),
        ("8 Performance study", 12, 2),
        ("9 Testing, documentation, report", 14, 2),
    ]
    figure, axis = plt.subplots(figsize=(7.2, 3.2))
    for index, (label, start, length) in enumerate(tasks):
        axis.barh(index, length, left=start, color="#3b6ea5", height=0.55)
        span = f"week {start + 1}" if length == 1 else f"week {start + 1}-{start + length}"
        axis.text(start + length + 0.1, index, span, va="center", fontsize=8)
    axis.set_yticks(range(len(tasks)))
    axis.set_yticklabels([task[0] for task in tasks], fontsize=9)
    axis.invert_yaxis()
    axis.set_xlabel("week")
    axis.set_xlim(0, 17)
    axis.set_title("Project schedule (Gantt chart)")
    axis.grid(axis="x", alpha=0.3)
    figure.tight_layout()
    path = FIGURES / "gantt.png"
    figure.savefig(path, dpi=170)
    plt.close(figure)
    return path


def main() -> int:
    written = render_diagrams()
    written += render_sequences()
    written.append(render_use_case())
    written.append(render_gantt())
    for path in written:
        print(f"wrote {path.relative_to(ROOT)}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
