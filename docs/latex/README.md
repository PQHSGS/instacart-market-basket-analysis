# Authoring and PDF build

The two Markdown manuscripts are the editing source. Pandoc exports native LaTeX; the deck uses Beamer. TikZ figures are editable LaTeX and the charts are vector PDFs regenerated from retained numerical receipts. This build starts no Docker, Spark, Kafka or Kubernetes services.

## Deliverables

- [Audience deck](../../output/pdf/presentation.pdf): visual argument with three backup slides. Speaker notes remain in the Beamer source.
- [Printed report](../../output/pdf/report.pdf): full explanation, definitions, experiment controls, limitations and optimization ledger.
- [Beamer source](presentation.tex) and [report source](report.tex): generated exports; edit the Markdown then rebuild to avoid drift.

## Content division

| Medium | Its job | What goes elsewhere |
|---|---|---|
| Slides | Explain the problem and major choices with examples, charts and diagrams | Full feature dictionary and optimization ledger belong in the report |
| Speech | Explain why a choice follows, interpret figures and connect ideas | Do not read visible slide text verbatim |
| Demo | Test a stated before/after proposition on observable state | Source details and lengthy setup remain in the runbook/report |
| Report | Stand alone in print with exact logic, scope, equations and limitations | It need not copy every demo action as a narrative |

There are exactly two PDF deliverables. The English speaking script and demo checks stay in `PresentationFlow.md` notes and in the native Beamer source.

The full deck is an argument draft, not a committed duration. Choose the final spoken path after reviewing content. Keep every selected result's scope caption. The worked history is illustrative; the data profile is measured; pair expansion and cache curves are derived; the October runtime charts are historical. Kubernetes success is team-reported, with the original receipt unavailable among inspected authoring materials.

## Rebuild

Install Python with `matplotlib`, Pandoc, and a TeX distribution providing `pdflatex`, Beamer, TikZ, Latin Modern and the usual Pandoc LaTeX packages. The analysis script additionally uses the repository's NumPy, PyArrow and PyYAML dependencies. Pipeline/runtime dependencies are unchanged.

From the repository root:

```sh
python scripts/docs/build_documents.py
```

If Pandoc is not on PATH, pass `--pandoc /path/to/pandoc` or set `PANDOC`. The script generates charts, exports LaTeX and compiles each document twice for the table of contents and references. It uses the compact retained receipts, so the full dataset is not required to rebuild the PDFs.

To explicitly refresh the descriptive dataset figures from the six existing cleaned Parquet files:

```sh
python scripts/docs/profile_dataset.py
python scripts/docs/build_documents.py
```

This is an offline profile of all prior interactions, not a distributed performance benchmark. It validates order-product uniqueness and prior basket counts, then retains input hashes, the analysis hash and compact aggregate distributions in `docs/assets/dataset-profile.json`. The bounded uniqueness scan requires facts ordered by order ID and fails explicitly if that condition is absent. No source files are changed and no dataset download is attempted.

The build reads the October batch and C8B receipts as historical evidence. Do not relabel those measurements as the latest source or Kubernetes runtime. The original receipts remain untouched. Before submission, add required institutional/team front matter and attach any recovered original Kubernetes receipt. The report cross-checks the assignment in Appendix D and uses the required four-part lesson format with all eleven lesson categories. The proposal remains a marked historical reference.
