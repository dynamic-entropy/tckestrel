# TCKestrel and XrdHover website

Source of [the public site](https://dynamic-entropy.github.io/tckestrel/). This branch shares no history with `master`, which contains the application. Every push to `website` builds, checks and deploys the site through GitHub Actions.

## Preview

You need Python 3.12 or later, Node, and a TCKestrel checkout at the commit named in `.github/workflows/pages.yml`.

```sh
python3 -m venv .venv
. .venv/bin/activate
pip install -r requirements.txt
python traces.py --tckestrel ../tckestrel --check
node check.js
mkdocs build --strict
python verify.py
mkdocs serve
```

## What is where

- `docs/*.md` contains the pages and `mkdocs.yml` the navigation. `hooks.py` fills in the diagrams from `diagrams/`, the time scale chart and the text version of the scenarios.
- `traces.py` runs TCKestrel's own control loop against a simulated queue and writes `docs/data/`. Don't edit those files by hand.
- `docs/assets/plan.js` repeats the planner's arithmetic. `docs/assets/bucket.js` models the token bucket. `check.js` tests both.

## Moving to a newer TCKestrel or XrdHover

1. Change the commit in `pages.yml` and in the GitHub links under `docs/`, line numbers included.
2. Run `traces.py` without `--check`. If an assertion fails, the controller's behaviour changed, so the text beside it needs a new look.
3. Update the version in `xrdhover.md`.
