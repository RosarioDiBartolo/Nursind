"""Independent visual coverage entry point."""
from _bootstrap import bootstrap
bootstrap()
from core.punch_coverage.visual_coverage_cli import main
if __name__=='__main__':main()
