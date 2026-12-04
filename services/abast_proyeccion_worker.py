"""Worker Prefect dedicado 24/7 para el deployment diario de Abastecimiento Pilar."""

from __future__ import annotations

import os
import sys
from pathlib import Path

from dotenv import load_dotenv

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

load_dotenv(ROOT / ".env")
os.environ.setdefault("PREFECT_API_URL", "http://100.119.64.12:4200/api")

import prefect.runner.runner as _runner_mod  # noqa: E402
from prefect import serve  # noqa: E402
from prefect.client.orchestration import PrefectClient  # noqa: E402
from prefect.client.schemas.schedules import CronSchedule  # noqa: E402
from prefect.events.clients import NullEventsClient  # noqa: E402
from prefect.runner._state_proposer import StateProposer  # noqa: E402

from flows.forecasting.flow_galan_abast_proyeccion import (  # noqa: E402
    flow_galan_abast_proyeccion,
)

# Compatibilidad Prefect client 3.9.0 -> Prefect server 3.6.9:
# 1) Excluye 'replaces: None' en schedules de create_deployment.
# 2) Evita fallo de handshake websocket en /api/events/in del Runner.
# 3) Evita doble transicion Pending->Submitting rechazada por server 3.6.9.
_orig_request = PrefectClient.request


async def _compat_request(self, method, path, params=None, **kwargs):
    if method == "POST" and path == "/deployments/" and isinstance(kwargs.get("json"), dict):
        payload = kwargs["json"]
        for sched in payload.get("schedules") or []:
            if isinstance(sched, dict) and sched.get("replaces") is None:
                sched.pop("replaces", None)
    return await _orig_request(self, method, path, params=params, **kwargs)


async def _compat_propose_submitting(self, flow_run):
    return True


PrefectClient.request = _compat_request
_runner_mod.get_events_client = lambda *args, **kwargs: NullEventsClient()
StateProposer.propose_submitting = _compat_propose_submitting

if __name__ == "__main__":
    deployment_galan_abast_proyeccion = flow_galan_abast_proyeccion.to_deployment(
        name="schedule-galan-abast-proyeccion-daily",
        version="1.0",
        tags=["produccion", "galan", "abastecimiento", "forecasting", "daily"],
        schedule=CronSchedule(cron="30 5 * * *", timezone="America/Bogota"),
        description=(
            "Recálculo diario causal de dwh_galan.fact_abast_proyeccion (h=1..28) "
            "tras ingesta y vistas Pilar."
        ),
    )
    serve(deployment_galan_abast_proyeccion)
