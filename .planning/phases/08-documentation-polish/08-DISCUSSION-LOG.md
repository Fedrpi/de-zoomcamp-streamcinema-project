# Phase 8: Documentation & Polish - Discussion Log

> **Audit trail only.** Do not use as input to planning, research, or execution agents.
> Decisions captured in CONTEXT.md — this log preserves the analysis.

**Date:** 2026-03-28
**Phase:** 08-documentation-polish
**Mode:** discuss
**Areas analyzed:** README depth, Architecture diagram, Reproducibility verification, DAG & dbt documentation

## Assumptions Presented

### README Depth
| Option | Description |
|--------|-------------|
| Quick-start first | Lead with prerequisites + setup commands, brief "how it works" |
| Comprehensive | Full per-layer explanation, troubleshooting, ~5+ pages |

### Architecture Diagram
| Option | Description |
|--------|-------------|
| Mermaid in README | Embedded, renders on GitHub, no extra files |
| PNG file + embed | Designed export, more visual control |
| Excalidraw | Source-file-based, exportable to PNG |

### Reproducibility Verification
| Option | Description |
|--------|-------------|
| Document + `make verify` | New Makefile target checking services/endpoints |
| Document only | Manual verify + `make status` snapshot in README |
| CI smoke test | GitHub Actions workflow |

### DAG & dbt Documentation
| Option | Description |
|--------|-------------|
| Docstrings + dbt descriptions | Inline code changes + dbt docs site |
| README section only | Project Structure section in README prose |
| Full dbt docs site | Complete dbt description coverage |

## Corrections Made

### Architecture Diagram
- **Original assumption:** Mermaid embedded in README (recommended default)
- **User correction:** Excalidraw format — source file saved in repo, exported as PNG for README embed
- **Reason:** User explicitly wants Excalidraw

### README depth — additions
- **User note:** README must include project intro (DataTalks.Club Zoomcamp context), data description, and technologies section
- **Applied:** Added as D-01/D-02 decisions with explicit section ordering

### DAG & dbt Documentation
- **User chose:** README section only (no inline code changes)
- **Applied:** D-10/D-11 — "Project Structure" section in README describing DAG purposes and dbt layers; no docstrings or dbt description fields

### Reproducibility
- **User chose:** Document only (no `make verify` target)
- **Applied:** D-07/D-08/D-09

## No Corrections
- README quick-start-first structure: confirmed

## External Research
No external research performed — all decisions derivable from existing codebase and requirements.
