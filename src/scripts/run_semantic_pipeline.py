"""Compatibility entry point for the unified runner in semantic mode."""
from run_pipeline import main

if __name__ == "__main__":
    raise SystemExit(main(default_semantic=True))
