import os

from prefect import serve

from flows import (
    tema_demo_run_historical_simulation,
)

if __name__ == "__main__":
    assert "PREFECT_API_URL" in os.environ
    print(f"Serving flows for {os.environ['PREFECT_API_URL']}")

    deploy6 = tema_demo_run_historical_simulation.to_deployment(
        name="tema_demo_test-deploy6",
        tags=["Reinout van Rees", "tema"],
        description="Code found at: https://github.com/nens/prefect-tema-demo",
    )

    serve(deploy6, limit=10)
