"""The environment fixture, as in Temporal's samples-python/tests/conftest.py."""

import os

import pytest_asyncio
from temporalio.testing import WorkflowEnvironment


def pytest_addoption(parser):
    parser.addoption("--workflow-environment", choices=["time-skipping", "time-skipping-v2", "local"], default="time-skipping")
    parser.addoption("--environment-per", choices=["session", "function"], default="session")


def scope(fixture_name, config):
    return config.getoption("--environment-per")


@pytest_asyncio.fixture(scope=scope, loop_scope="session")
async def env(request):
    # The servers are downloaded beforehand. Without a path the SDK does it.
    dev_server = os.environ["TEMPORAL_DEV_SERVER"]
    kind = request.config.getoption("--workflow-environment")
    if kind == "time-skipping":
        env = await WorkflowEnvironment.start_time_skipping(test_server_existing_path=os.environ["TEMPORAL_TEST_SERVER"])
    elif kind == "time-skipping-v2":
        # The server has this off by default. The SDK's own tests turn it on.
        env = await WorkflowEnvironment.start_time_skipping_v2(
            dev_server_existing_path=dev_server,
            dev_server_extra_args=["--dynamic-config-value", "system.workflowTimeSkippingEnabled=true"],
        )
    else:
        env = await WorkflowEnvironment.start_local(dev_server_existing_path=dev_server)
    yield env
    await env.shutdown()


@pytest_asyncio.fixture(loop_scope="session")
async def client(env):
    return env.client
