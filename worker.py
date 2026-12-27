"""Runs the provisioning workflow and activities.

    python worker.py

Kill it with Ctrl-C at any point during a run and start it again: the
workflow continues exactly where it left off.
"""

import asyncio
import logging
import os
from concurrent.futures import ThreadPoolExecutor

from temporalio.client import Client
from temporalio.worker import Worker

from provisioning.activities import ProvisioningActivities
from provisioning.cloud import get_cloud
from provisioning.models import TASK_QUEUE
from provisioning.workflow import ProvisionEnvironmentWorkflow


async def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(message)s",
                        datefmt="%H:%M:%S")
    client = await Client.connect(os.environ.get("TEMPORAL_ADDRESS", "localhost:7233"))
    acts = ProvisioningActivities(get_cloud())
    with ThreadPoolExecutor(max_workers=20) as pool:
        worker = Worker(client, task_queue=TASK_QUEUE,
                        workflows=[ProvisionEnvironmentWorkflow],
                        activities=acts.all(), activity_executor=pool)
        print(f"Worker listening on task queue '{TASK_QUEUE}' "
              f"(cloud: {os.environ.get('CLOUD_PROVIDER', 'fake')})")
        await worker.run()


if __name__ == "__main__":
    asyncio.run(main())
