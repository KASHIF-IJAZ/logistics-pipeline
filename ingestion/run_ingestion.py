import logging
import time
from pathlib import Path
import sys

sys.path.insert(0, str(Path(__file__).parent.parent))

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s  %(levelname)-8s  %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S"
)
log = logging.getLogger("logistics-pipeline")

def run_task(name, func, retries=2):
    for attempt in range(1, retries + 2):
        try:
            log.info(f"  ┌─ {name}  (attempt {attempt})")
            result = func()
            log.info(f"  └─ OK {name}")
            return result
        except Exception as e:
            log.error(f"  └─ FAIL {name}: {e}")
            if attempt <= retries:
                time.sleep(3)
            else:
                raise

def main():
    from datetime import datetime
    log.info("=" * 55)
    log.info("  Logistics Pipeline — Phase 1 Ingestion")
    log.info(f"  {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")
    log.info("=" * 55)

    def ingest_dims():
        from ingestion.generate_dimensions import generate_all_dimensions
        generate_all_dimensions()

    def ingest_facts():
        from ingestion.generate_facts import generate_all_facts
        generate_all_facts()

    run_task("generate_dimensions", ingest_dims)
    run_task("generate_facts",      ingest_facts)

    log.info("=" * 55)
    log.info("  Phase 1 ingestion complete")
    log.info("=" * 55)

if __name__ == "__main__":
    main()