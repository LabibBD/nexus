"""Run the standard harness with the optional API pool experiment overlay."""

from benchmarks import run

if __name__ == "__main__":
    run.COMPOSE.extend(["-f", "benchmarks/pool.compose.yaml"])
    run.main()
