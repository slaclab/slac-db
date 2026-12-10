#!/usr/bin/env python3
"""Export Oracle LCLS elements csv using the source tree without installing slac-db."""

import sys
from pathlib import Path

# only needed until csv branch merged into main
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from slac_db.create.lcls_elements import get_lcls_elements_csv
#from slac_db.create.lcls_elements import _load
reference_csv = Path(__file__).resolve().parents[1].joinpath(
    "slac_db", "package_data", "lcls_elements.csv"
)

# def summarize_elements_csv(path):
#     # Summary used to check an export is not active-only before building DBs.
#     header, data = _load(path)
#     return {
#         "columns": len(header),
#         "rows": len(data),
#         "active": sum(1 for r in data if r.get("Active") == "A"),
#         "inactive": sum(1 for r in data if r.get("Active") == "I"),
#         "areas": len({r["Area"] for r in data}),
#     }


if __name__ == "__main__":
    output = Path(__file__).resolve().parents[1].joinpath(
        "slac_db", "package_data", "test_lcls_elements.csv"
    )
    get_lcls_elements_csv(csv_output=output)

    # # Quick report for a new export: `python tests/test_lcls_elements_csv.py <csv> [...]`
    # paths = sys.argv[1:] or [str(reference_csv)]
    # print(f"{'file':40} {'rows':>7} {'active':>7} {'inactive':>8} {'areas':>6}")
    # for p in paths:
    #     s = summarize_elements_csv(p)
    #     name = p.rsplit("/", 1)[-1]
    #     print(f"{name:40} {s['rows']:>7} {s['active']:>7} {s['inactive']:>8} {s['areas']:>6}")
