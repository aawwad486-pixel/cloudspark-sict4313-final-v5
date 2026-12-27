# Benchmark results

The recorded runs file is `runs_colab.csv` (synthetic workload, Spark 4.2.1). To rebuild the outputs:

```bash
python bench/fill_report.py --runs docs/results/benchmark/runs_colab.csv
```

Outputs in this folder:

* `table.md` - the table in section 4.3.3 of the report, with the derived values as in the CSV
* `runtime.png` - mean runtime per configuration (section 4.3.3)
* `speedup.png` - speedup and efficiency (section 4.3.3)
* `validation.json` - what the script checked and any problem it found

The script does not fill in missing values. A missing run time, or a mean, standard
deviation or speedup that does not match the run times, is reported as a problem. The baseline is the first
row, `1x (p=2)`: 2 partitions on `local[*]`, not one worker.
