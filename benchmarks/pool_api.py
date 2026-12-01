"""Apply a benchmark-only API pool limit without changing production defaults."""

import os
from functools import wraps

from nexus.db import session
from nexus.serve import main

if __name__ == "__main__":
    overflow = int(os.environ["NEXUS_BENCH_API_MAX_OVERFLOW"])
    if not 0 <= overflow <= 27:
        raise ValueError("Benchmark API pool overflow must be between 0 and 27")
    original = session.create_engine

    @wraps(original)
    def create_engine(database_url, **options):
        return original(database_url, **{**options, "max_overflow": overflow})

    session.create_engine = create_engine
    main()
