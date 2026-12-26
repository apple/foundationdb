#!/usr/bin/env python3

import shutil
import os
import subprocess
import logging
import functools
import json
import tempfile
import threading
import time
import random
import itertools
import signal
import xml.etree.ElementTree as ET
from argparse import ArgumentParser, RawDescriptionHelpFormatter


def enable_logging(level=logging.DEBUG):
    """Enable logging in the function with the specified logging level

    Args:
        level (logging.<level>, optional): logging level for the decorated function. Defaults to logging.ERROR.
    """

    def func_decorator(func):
        @functools.wraps(func)
        def wrapper(*args, **kwargs):
            # initialize logger
            logger = logging.getLogger(func.__name__)
            logger.setLevel(level)
            # set logging format
            handler = logging.StreamHandler()
            handler_format = logging.Formatter(
                "[%(asctime)s] - %(filename)s:%(lineno)d - %(levelname)s - %(name)s - %(message)s"
            )
            handler.setFormatter(handler_format)
            handler.setLevel(level)
            logger.addHandler(handler)
            # log the start and the end of the function call
            logger.debug("STARTED")
            # pass the logger to the decorated function
            result = func(logger, *args, **kwargs)
            logger.debug("FINISHED")
            return result

        return wrapper

    return func_decorator


def run_fdbcli_command(*args):
    """run the fdbcli statement: fdbcli --exec '<arg1> <arg2> ... <argN>'.

    Returns:
        string: Console output from fdbcli
    """
    commands = command_template + ["{}".format(" ".join(args))]
    process = subprocess.run(commands, stdout=subprocess.PIPE, env=fdbcli_env)
    return process.stdout.decode("utf-8").strip()


def run_fdbcli_command_and_get_error(*args):
    """run the fdbcli statement: fdbcli --exec '<arg1> <arg2> ... <argN>'.

    Returns:
        string: Stderr output from fdbcli
    """
    commands = command_template + ["{}".format(" ".join(args))]
    return (
        subprocess.run(
            commands, stdout=subprocess.PIPE, stderr=subprocess.PIPE, env=fdbcli_env
        )
        .stderr.decode("utf-8")
        .strip()
    )


@enable_logging()
def advanceversion(logger):
    # get current read version
    version1 = int(run_fdbcli_command("getversion"))
    logger.debug("Read version: {}".format(version1))
    # advance version to a much larger value compared to the current version
    version2 = version1 * 10000
    logger.debug("Advanced to version: " + str(version2))
    run_fdbcli_command("advanceversion", str(version2))
    # after running the advanceversion command,
    # check the read version is advanced to the specified value
    version3 = int(run_fdbcli_command("getversion"))
    logger.debug("Read version: {}".format(version3))
    assert version3 >= version2
    # advance version to a smaller value compared to the current version
    # this should be a no-op
    run_fdbcli_command("advanceversion", str(version1))
    # get the current version to make sure the version did not decrease
    version4 = int(run_fdbcli_command("getversion"))
    logger.debug("Read version: {}".format(version4))
    assert version4 >= version3


@enable_logging()
def maintenance(logger):
    # expected fdbcli output when running 'maintenance' while there's no ongoing maintenance
    no_maintenance_output = "No ongoing maintenance."
    output1 = run_fdbcli_command("maintenance")
    assert output1 == no_maintenance_output
    # set maintenance on a fake zone id for 10 seconds
    run_fdbcli_command("maintenance", "on", "fake_zone_id", "10")
    # show current maintenance status
    output2 = run_fdbcli_command("maintenance")
    logger.debug("Maintenance status: " + output2)
    items = output2.split(" ")
    # make sure this specific zone id is under maintenance
    assert "fake_zone_id" in items
    logger.debug("Remaining time(seconds): " + items[-2])
    assert 0 < int(items[-2]) < 10
    # turn off maintenance
    run_fdbcli_command("maintenance", "off")
    # check maintenance status
    output3 = run_fdbcli_command("maintenance")
    assert output3 == no_maintenance_output


@enable_logging()
def setclass(logger):
    # get all processes' network addresses
    output1 = run_fdbcli_command("setclass")
    logger.debug(output1)
    # except the first line, each line is one process
    process_types = output1.split("\n")[1:]
    assert len(process_types) == args.process_number
    addresses = []
    for line in process_types:
        assert "127.0.0.1" in line
        # check class type
        assert "unset" in line
        # check class source
        assert "command_line" in line
        # check process' network address
        network_address = ":".join(line.split(":")[:2])
        logger.debug("Network address: {}".format(network_address))
        addresses.append(network_address)
    random_address = random.choice(addresses)
    logger.debug("Randomly selected address: {}".format(random_address))
    # set class to a random valid type
    class_types = [
        "storage",
        "transaction",
        "resolution",
        "commit_proxy",
        "grv_proxy",
        "master",
        "stateless",
        "log",
        "router",
        "cluster_controller",
        "fast_restore",
        "data_distributor",
        "coordinator",
        "ratekeeper",
        "backup",
    ]
    random_class_type = random.choice(class_types)
    logger.debug("Change to type: {}".format(random_class_type))
    run_fdbcli_command("setclass", random_address, random_class_type)
    # check the set successful
    output2 = run_fdbcli_command("setclass")
    logger.debug(output2)
    assert random_address in output2
    process_types = output2.split("\n")[1:]
    # check process' network address
    for line in process_types:
        if random_address in line:
            # check class type changed to the specified value
            assert random_class_type in line
            # check class source
            assert "set_class" in line
    # set back to unset
    run_fdbcli_command("setclass", random_address, "unset")
    # Attempt to set an invalid address and check error message
    output3 = run_fdbcli_command("setclass", "0.0.0.0:4000", "storage")
    logger.debug(output3)
    assert "No matching addresses found" in output3
    # Verify setclass did not execute
    output4 = run_fdbcli_command("setclass")
    logger.debug(output4)
    # except the first line, each line is one process
    process_types = output4.split("\n")[1:]
    assert len(process_types) == args.process_number
    addresses = []
    for line in process_types:
        assert "127.0.0.1" in line
        # check class type
        assert "unset" in line
        # check class source
        assert "command_line" in line or "set_class" in line


def lock_database():
    lines = run_fdbcli_command("lock").split("\n")
    assert lines[1] == "Database locked."
    return lines[0][-32:]


def unlock_database(lock_uid, timeout=30):
    process = subprocess.Popen(
        command_template + ["unlock " + lock_uid],
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        env=fdbcli_env,
    )
    timer = threading.Timer(timeout, process.kill)
    timer.start()
    try:
        process.stdout.readline()
        # The random passphrase we need to confirm to proceed the unlocking
        passphrase = process.stdout.readline()
        output, _ = process.communicate(input=passphrase)
    finally:
        timer.cancel()
        process.kill()
        process.wait()
    output = output.decode("utf-8").strip()
    assert output == "Database unlocked.", "exit={} stdout={}".format(
        process.returncode, output
    )


@enable_logging()
def lockAndUnlock(logger):
    # lock an unlocked database, should be successful
    lock_uid = lock_database()
    logger.debug("UID: {}".format(lock_uid))
    assert get_value_from_status_json(True, "cluster", "database_lock_state", "locked")
    # lock a locked database, should get the error code 1038
    output2 = run_fdbcli_command_and_get_error("lock")
    assert output2 == "ERROR: Database is locked (1038)"
    # unlock the database
    unlock_database(lock_uid)
    assert not get_value_from_status_json(
        True, "cluster", "database_lock_state", "locked"
    )


@enable_logging()
def exclude_on_locked_database(logger):
    lock_uid = lock_database()
    try:
        process = subprocess.run(
            command_template + ["exclude"],
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            env=fdbcli_env,
            timeout=30,
        )
        output = process.stdout.decode("utf-8")
        assert (
            process.returncode == 0
            and "There are currently no servers or localities excluded from the database."
            in output
        ), "exit={} stdout={} stderr={}".format(
            process.returncode, output, process.stderr.decode("utf-8")
        )
    finally:
        unlock_database(lock_uid)
    assert not get_value_from_status_json(
        True, "cluster", "database_lock_state", "locked"
    )


def expensive_data_check_empty_all():
    result = subprocess.run(
        command_template + ["expensive_data_check all; sleep 0"],
        capture_output=True,
        env=fdbcli_env,
    )
    assert result.returncode != 0, (result.stdout, result.stderr)
    assert b"ERROR: no processes to check" in result.stderr, result.stderr
    assert b"remaining commands will not be executed" in result.stdout, result.stdout
    assert b">>> sleep 0" not in result.stdout, result.stdout


@enable_logging()
def kill(logger):
    output1 = run_fdbcli_command("kill")
    lines = output1.split("\n")
    assert len(lines) == 2
    assert lines[1].startswith("127.0.0.1:")
    address = lines[1]
    logger.debug("Address: {}".format(address))
    old_generation = get_value_from_status_json(False, "cluster", "generation")
    # This is currently an issue with fdbcli,
    # where you need to first run 'kill' to initialize processes' list
    # and then specify the certain process to kill
    process = subprocess.Popen(
        command_template[:-1],
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        env=fdbcli_env,
    )
    #
    output2, err = process.communicate(
        input="kill; kill {}; sleep 1\n".format(address).encode()
    )
    logger.debug(output2)
    # wait for a second for the cluster recovery
    time.sleep(1)
    new_generation = get_value_from_status_json(True, "cluster", "generation")
    logger.debug("Old: {}, New: {}".format(old_generation, new_generation))
    assert new_generation > old_generation


@enable_logging()
def killall(logger):
    # test is designed to make sure 'kill all' sends all requests simultaneously
    old_generation = get_value_from_status_json(False, "cluster", "generation")
    # This is currently an issue with fdbcli,
    # where you need to first run 'kill' to initialize processes' list
    # and then specify the certain process to kill
    process = subprocess.Popen(
        command_template[:-1],
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        env=fdbcli_env,
    )
    output, error = process.communicate(input="kill; kill all; sleep 1\n".encode())
    logger.debug(output)
    # wait for a second for the cluster recovery
    time.sleep(1)
    new_generation = get_value_from_status_json(True, "cluster", "generation")
    logger.debug(
        "Old generation: {}, New generation: {}".format(old_generation, new_generation)
    )
    # Make sure the kill is not happening sequentially
    # Pre: each recovery will increase the generated number by 2
    # Relax the condition to allow one additional recovery happening when we fetched the old generation
    assert new_generation <= (old_generation + 4)


@enable_logging()
def suspend(logger):
    if not shutil.which("pidof"):
        logger.debug("Skipping suspend test. Pidof not available")
        return
    output1 = run_fdbcli_command("suspend")
    lines = output1.split("\n")
    assert len(lines) == 2
    assert lines[1].startswith("127.0.0.1:")
    address = lines[1]
    logger.debug("Address: {}".format(address))
    db_available = get_value_from_status_json(
        False, "client", "database_status", "available"
    )
    assert db_available
    # use pgrep to get the pid of the fdb process
    pinfos = (
        subprocess.check_output(["pgrep", "-a", "fdbserver"])
        .decode()
        .strip()
        .split("\n")
    )
    port = address.split(":")[1]
    logger.debug("Port: {}".format(port))
    # use the port number to find the exact fdb process we are connecting to
    # auxiliary processes may not provide `datadir` in the command line
    pinfo = list(filter(lambda x: port in x and "datadir" in x, pinfos))
    assert len(pinfo) == 1
    pid = pinfo[0].split(" ")[0]
    logger.debug("Pid: {}".format(pid))
    process = subprocess.Popen(
        command_template[:-1],
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        env=fdbcli_env,
    )
    # suspend the process for enough long time
    output2, err = process.communicate(
        input="suspend; suspend 3600 {}; sleep 1\n".format(address).encode()
    )
    # the cluster should be unavailable after the only process being suspended
    assert not get_value_from_status_json(
        False, "client", "database_status", "available"
    )
    # check the process pid still exists
    pids = subprocess.check_output(["pidof", "fdbserver"]).decode().strip()
    logger.debug("PIDs: {}".format(pids))
    assert pid in pids
    # kill the process by pid
    kill_output = subprocess.check_output(["kill", pid]).decode().strip()
    logger.debug("Kill result: {}".format(kill_output))
    # The process should come back after a few time
    duration = 0  # seconds we already wait
    while (
        not get_value_from_status_json(False, "client", "database_status", "available")
        and duration < 60
    ):
        logger.debug("Sleep for 1 second to wait cluster recovery")
        time.sleep(1)
        duration += 1
    # at most after 60 seconds, the cluster should be available
    assert get_value_from_status_json(False, "client", "database_status", "available")


@enable_logging()
def versionepoch(logger):
    version1 = run_fdbcli_command("versionepoch")
    assert version1 == "Version epoch is unset"
    version2 = run_fdbcli_command("versionepoch get")
    assert version2 == "Version epoch is unset"
    version3 = run_fdbcli_command("versionepoch commit")
    assert (
        version3
        == "Must set the version epoch before committing it (see `versionepoch enable`)"
    )
    version4 = run_fdbcli_command("versionepoch enable")
    assert (
        version4
        == "Version epoch enabled. Run `versionepoch commit` to irreversibly jump to the target version"
    )
    version5 = run_fdbcli_command("versionepoch get")
    assert version5 == "Current version epoch is 0"
    version6 = run_fdbcli_command("versionepoch set 10")
    assert (
        version6
        == "Version epoch enabled. Run `versionepoch commit` to irreversibly jump to the target version"
    )
    version7 = run_fdbcli_command("versionepoch get")
    assert version7 == "Current version epoch is 10"
    run_fdbcli_command("versionepoch disable")
    version8 = run_fdbcli_command("versionepoch get")
    assert version8 == "Version epoch is unset"
    version9 = run_fdbcli_command("versionepoch enable")
    assert (
        version9
        == "Version epoch enabled. Run `versionepoch commit` to irreversibly jump to the target version"
    )
    version10 = run_fdbcli_command("versionepoch get")
    assert version10 == "Current version epoch is 0"
    version11 = run_fdbcli_command("versionepoch commit")
    assert version11.startswith("Current read version is ")
    # the test can trigger recovery, thus we wait until the recovery is finished to move to the next test
    wait_for_database_fully_recovered(logger)


def get_value_from_status_json(retry, *args):
    while True:
        result = json.loads(run_fdbcli_command("status", "json"))
        if result["client"]["database_status"]["available"] or not retry:
            break
    for arg in args:
        assert arg in result
        result = result[arg]

    return result


def status_json_file_region_failover_message():
    status_json = {
        "client": {
            "cluster_file": {"path": "fdb.cluster", "up_to_date": True},
            "coordinators": {"coordinators": [], "quorum_reachable": True},
            "database_status": {"available": True, "healthy": False},
            "messages": [],
            "timestamp": 1417807090,
        },
        "cluster": {
            "configuration": {
                "redundancy_mode": "three_data_hall",
                "storage_engine": "ssd-2",
                "coordinators_count": 3,
                "excluded_servers": [],
            },
            "data": {"state": {"name": "healthy", "healthy": True}},
            "fault_tolerance": {
                "max_zone_failures_without_losing_availability": -1,
                "max_zone_failures_without_losing_data": -1,
            },
            "logs": [
                {
                    "epoch": 1,
                    "current": True,
                    "begin_version": 1,
                    "possibly_losing_data": False,
                    "log_interfaces": [
                        {
                            "id": "aaaaaaaaaaaaaaaa",
                            "healthy": False,
                            "address": "1.1.1.1:4500",
                        }
                    ],
                }
            ],
            "machines": {},
            "processes": {},
        },
    }

    with tempfile.NamedTemporaryFile(mode="w", suffix=".json") as status_file:
        json.dump(status_json, status_file)
        status_file.flush()
        result = subprocess.run(
            [command_template[0], "--status-from-json", status_file.name],
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            env=fdbcli_env,
        )

    stdout = result.stdout.decode("utf-8")
    stderr = result.stderr.decode("utf-8")
    assert result.returncode == 0, stderr
    assert "Warning: the database may have availability loss." in stdout
    assert "may have data loss" not in stdout


def status_json_file_missing_data_remote_region_message():
    primary_line = "UNHEALTHY: No replicas remain of some data"
    missing_data = {
        "healthy": False,
        "name": "missing_data",
        "description": "No replicas remain of some data",
        "min_replicas_remaining": 0,
    }

    def team_tracker(is_primary, name, healthy, state=None):
        if state is None:
            state = {"healthy": healthy, "name": name, "min_replicas_remaining": 3}
        return {
            "primary": is_primary,
            "in_flight_bytes": 0,
            "unhealthy_servers": 0,
            "state": state,
        }

    def get_status_text(usable_regions, team_trackers, data_state=missing_data):
        configuration = {
            "redundancy_mode": "double",
            "storage_engine": "ssd-2",
            "coordinators_count": 1,
            "excluded_servers": [],
        }
        if usable_regions is not None:
            configuration["usable_regions"] = usable_regions
        status_json = {
            "client": {
                "cluster_file": {"path": "fdb.cluster", "up_to_date": True},
                "coordinators": {"coordinators": [], "quorum_reachable": True},
                "database_status": {"available": True, "healthy": False},
                "messages": [],
                "timestamp": 1417807090,
            },
            "cluster": {
                "configuration": configuration,
                "data": {"state": data_state, "team_trackers": team_trackers},
                "fault_tolerance": {
                    "max_zone_failures_without_losing_availability": 1,
                    "max_zone_failures_without_losing_data": 1,
                },
                "logs": [
                    {
                        "epoch": 1,
                        "current": True,
                        "begin_version": 1,
                        "possibly_losing_data": False,
                        "log_interfaces": [],
                    }
                ],
                "machines": {},
                "processes": {},
            },
        }
        with tempfile.NamedTemporaryFile(mode="w", suffix=".json") as status_file:
            json.dump(status_json, status_file)
            status_file.flush()
            result = subprocess.run(
                [command_template[0], "--status-from-json", status_file.name],
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                env=fdbcli_env,
            )
        assert result.returncode == 0, result.stderr.decode("utf-8")
        return result.stdout.decode("utf-8")

    def expected_line(remote_summary):
        return primary_line + " (primary); " + remote_summary + " (remote)"

    def assert_no_remote_summary(output):
        assert primary_line in output, output
        assert "(primary)" not in output, output

    primary_tracker = team_tracker(True, "missing_data", False, missing_data)

    remote_cases = [
        # (remote state name, remote healthy, expected summary)
        ("healthy", True, "Healthy replicas"),
        # A busy remote still holds a healthy copy.
        ("healthy_rebalancing", True, "Healthy replicas"),
        ("healing", False, "Healing replicas"),
        # Reports healthy before it holds a full copy.
        ("healthy_populating_region", True, "Populating replicas"),
        # The remote lost data too.
        ("missing_data", False, "No replicas remain of some data"),
    ]
    for name, healthy, summary in remote_cases:
        output = get_status_text(
            2, [primary_tracker, team_tracker(False, name, healthy)]
        )
        assert expected_line(summary) in output, (name, output)

    # Remote listed before the primary: order must not matter.
    output = get_status_text(2, [team_tracker(False, "healthy", True), primary_tracker])
    assert expected_line("Healthy replicas") in output, output

    # Single region with no remote entry: message unchanged.
    output = get_status_text(1, [primary_tracker])
    assert_no_remote_summary(output)

    # Primary healing (not missing_data): other branches are untouched.
    healing = {
        "healthy": False,
        "name": "healing",
        "description": "Only one replica remains of some data",
        "min_replicas_remaining": 1,
    }
    output = get_status_text(
        2,
        [
            team_tracker(True, "healing", False, healing),
            team_tracker(False, "healthy", True),
        ],
        healing,
    )
    assert "HEALING: Only one replica remains of some data" in output, output


@enable_logging()
def status_excluded_processes_message(logger):
    # get all coordinators' address
    coordinators = {
        c["address"]
        for c in get_value_from_status_json(
            True, "client", "coordinators", "coordinators"
        )
    }
    # Excluding the cluster controller's process forces a failover, and the new CC omits that process from status
    # until it re-registers.
    processes = get_value_from_status_json(True, "cluster", "processes")
    cluster_controllers = {
        p["address"]
        for p in processes.values()
        if any(r["role"] == "cluster_controller" for r in p.get("roles", []))
    }
    candidates = [
        a
        for a in get_fdb_process_addresses(logger)
        if a not in coordinators and a not in cluster_controllers
    ]
    # make sure that we do not exclude any coordinator process because excluding coordinator will print the warning
    assert candidates, "Need a process that is not a coordinator or the CC to exclude"
    excluded_address = random.choice(candidates)
    run_fdbcli_command("exclude", "FORCE", excluded_address)
    try:
        # The exclusion can trigger a recovery, during which status may be incomplete; retry until it settles.
        expected = "(excluded processes: 1; processes with errors: "
        deadline = time.time() + 20
        while True:
            status_output = run_fdbcli_command("status")
            logger.debug(status_output)
            if expected in status_output or time.time() > deadline:
                break
            time.sleep(1)
        assert expected in status_output
        assert "less " not in status_output
    finally:
        run_fdbcli_command("include", excluded_address)
        wait_for_database_fully_recovered(logger)


@enable_logging()
def consistencycheck(logger):
    consistency_check_on_output = "ConsistencyCheck is on"
    consistency_check_off_output = "ConsistencyCheck is off"
    output1 = run_fdbcli_command("consistencycheck")
    assert output1 == consistency_check_on_output
    run_fdbcli_command("consistencycheck", "off")
    output2 = run_fdbcli_command("consistencycheck")
    assert output2 == consistency_check_off_output
    run_fdbcli_command("consistencycheck", "on")
    output3 = run_fdbcli_command("consistencycheck")
    assert output3 == consistency_check_on_output


@enable_logging()
def datadistribution(logger):
    output1 = run_fdbcli_command("datadistribution", "off")
    assert output1 == "Data distribution is turned off."
    output2 = run_fdbcli_command("datadistribution", "on")
    assert output2 == "Data distribution is turned on."
    output3 = run_fdbcli_command("datadistribution", "disable", "ssfailure")
    assert output3 == "Data distribution is disabled for storage server failures."
    # While we disable ssfailure, maintenance should fail
    error_msg = run_fdbcli_command_and_get_error(
        "maintenance", "on", "fake_zone_id", "1"
    )
    assert (
        error_msg
        == "ERROR: Maintenance mode cannot be used while data distribution is disabled for storage server failures. Use 'datadistribution on' to reenable data distribution."
    )
    output4 = run_fdbcli_command("datadistribution", "enable", "ssfailure")
    assert output4 == "Data distribution is enabled for storage server failures."
    output5 = run_fdbcli_command("datadistribution", "disable", "rebalance")
    assert output5 == "Data distribution is disabled for rebalance."
    output6 = run_fdbcli_command("datadistribution", "enable", "rebalance")
    assert output6 == "Data distribution is enabled for rebalance."
    time.sleep(1)


def rangeconfig_coalesces_first_boundary():
    def show():
        return json.loads(run_fdbcli_command("rangeconfig show"))

    initial = show()
    run_fdbcli_command("rangeconfig set a b default")
    assert show() == initial
    run_fdbcli_command("rangeconfig set b c teamID 7")
    with_team = show()
    assert with_team["ranges"] == [
        {"begin": "b", "end": "c", "configuration": {"teamID": 7}}
    ]
    run_fdbcli_command("rangeconfig set a b replication 4")
    assert show()["numConfiguredRanges"] == 2
    run_fdbcli_command("rangeconfig set a b default")
    assert show() == with_team
    run_fdbcli_command("rangeconfig set b c default")
    assert show() == initial


@enable_logging()
def transaction(logger):
    """This test will cover the transaction related fdbcli commands.
    In particular,
    'begin', 'rollback', 'option'
    'getversion', 'get', 'getrange', 'clear', 'clearrange', 'set', 'commit'
    """
    err1 = run_fdbcli_command_and_get_error("set", "key", "value")
    assert (
        err1 == "ERROR: writemode must be enabled to set or clear keys in the database."
    )
    process = subprocess.Popen(
        command_template[:-1],
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        env=fdbcli_env,
    )
    transaction_flow = [
        "writemode on",
        "begin",
        "getversion",
        "set key value",
        "get key",
        "commit",
    ]
    output1, _ = process.communicate(input="\n".join(transaction_flow).encode())
    # split the output into lines
    lines = list(filter(len, output1.decode().split("\n")))[-4:]
    assert lines[0] == "Transaction started"
    read_version = int(lines[1])
    logger.debug("Read version {}".format(read_version))
    # line[1] is the printed read version
    assert lines[2] == "`key' is `value'"
    assert lines[3].startswith("Committed (") and lines[3].endswith(")")
    # validate commit version is larger than the read version
    commit_verion = int(lines[3][len("Committed (") : -1])
    logger.debug("Commit version: {}".format(commit_verion))
    assert commit_verion >= read_version
    # check the transaction is committed
    output2 = run_fdbcli_command("get", "key")
    assert output2 == "`key' is `value'"
    # test rollback and read-your-write behavior
    process = subprocess.Popen(
        command_template[:-1],
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        env=fdbcli_env,
    )
    transaction_flow = [
        "writemode on",
        "begin",
        "getrange a z",
        "clear key",
        "get key",
        # 'option on READ_YOUR_WRITES_DISABLE', 'get key',
        "rollback",
    ]
    output3, _ = process.communicate(input="\n".join(transaction_flow).encode())
    lines = list(filter(len, output3.decode().split("\n")))[-5:]
    # lines[0] == "Transaction started" and lines[1] == 'Range limited to 25 keys'
    assert lines[2] == "`key' is `value'"
    assert lines[3] == "`key': not found"
    assert lines[4] == "Transaction rolled back"
    # make sure the rollback works
    output4 = run_fdbcli_command("get", "key")
    assert output4 == "`key' is `value'"
    # test read_your_write_disable option and clear the inserted key
    process = subprocess.Popen(
        command_template[:-1],
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        env=fdbcli_env,
    )
    transaction_flow = [
        "writemode on",
        "begin",
        "option on READ_YOUR_WRITES_DISABLE",
        "clear key",
        "get key",
        "commit",
    ]
    output6, _ = process.communicate(input="\n".join(transaction_flow).encode())
    lines = list(filter(len, output6.decode().split("\n")))[-4:]
    assert lines[1] == "Option enabled for current transaction"
    # the get key should still return the value even we clear it in the transaction
    assert lines[2] == "`key' is `value'"
    # Check the transaction is committed
    output7 = run_fdbcli_command("get", "key")
    assert output7 == "`key': not found"


@enable_logging()
def clearrange_prefix(logger):
    """This test covers the clearrange fdbcli command with optional ENDKEY (prefix mode)."""
    # Test 1: clearrange without writemode should fail
    err1 = run_fdbcli_command_and_get_error("clearrange", "prefix")
    assert (
        err1 == "ERROR: writemode must be enabled to set or clear keys in the database."
    )
    # Test 2: set keys with a shared prefix and one without, then clearrange with prefix only
    process = subprocess.Popen(
        command_template[:-1],
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        env=fdbcli_env,
    )
    transaction_flow = [
        "writemode on",
        "set prefix_aaa val1",
        "set prefix_bbb val2",
        "set prefix_ccc val3",
        "set other_key val4",
        "clearrange prefix_",
        # verify prefix keys are gone
        "get prefix_aaa",
        "get prefix_bbb",
        "get prefix_ccc",
        # verify non-prefix key is still present
        "get other_key",
    ]
    output1, _ = process.communicate(input="\n".join(transaction_flow).encode())
    lines = list(filter(len, output1.decode().split("\n")))
    logger.debug("Output lines: {}".format(lines))
    # Find the get results (last 4 meaningful lines before the prompt)
    get_results = [l for l in lines if "not found" in l or "is `" in l]
    logger.debug("Get results: {}".format(get_results))
    assert len(get_results) == 4
    assert get_results[0] == "`prefix_aaa': not found"
    assert get_results[1] == "`prefix_bbb': not found"
    assert get_results[2] == "`prefix_ccc': not found"
    assert get_results[3] == "`other_key' is `val4'"
    # Cleanup: remove the remaining key
    process = subprocess.Popen(
        command_template[:-1],
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        env=fdbcli_env,
    )
    cleanup_flow = [
        "writemode on",
        "clear other_key",
    ]
    process.communicate(input="\n".join(cleanup_flow).encode())


def get_fdb_process_addresses(logger):
    # get all processes' network addresses
    output = run_fdbcli_command("kill")
    logger.debug(output)
    # except the first line, each line is one process
    addresses = output.split("\n")[1:]
    assert len(addresses) == args.process_number
    return addresses


@enable_logging(logging.DEBUG)
def coordinators(logger):
    # we should only have one coordinator for now
    output1 = run_fdbcli_command("coordinators")
    assert len(output1.split("\n")) > 2
    cluster_description = output1.split("\n")[0].split(": ")[-1]
    logger.debug("Cluster description: {}".format(cluster_description))
    coordinators = output1.split("\n")[1].split(": ")[-1]
    # verify the coordinator
    coordinator_list = get_value_from_status_json(
        True, "client", "coordinators", "coordinators"
    )
    assert len(coordinator_list) == 1
    assert coordinator_list[0]["address"] == coordinators
    # verify the cluster description
    assert get_value_from_status_json(True, "cluster", "connection_string").startswith(
        "{}:".format(cluster_description)
    )
    addresses = get_fdb_process_addresses(logger)
    # set all 5 processes as coordinators and update the cluster description
    new_cluster_description = "a_simple_description"
    run_fdbcli_command(
        "coordinators", *addresses, "description={}".format(new_cluster_description)
    )
    # verify now we have 5 coordinators and the description is updated
    output2 = run_fdbcli_command("coordinators")
    assert output2.split("\n")[0].split(": ")[-1] == new_cluster_description
    assert output2.split("\n")[1] == "Cluster coordinators ({}): {}".format(
        args.process_number, ",".join(addresses)
    )
    # Each half of a mixed failure can leave a quorum on its own. The
    # transaction must reject their union, just as it rejects locality-only
    # failures of the same majority. Prefer non-storage processes so the
    # capacity check does not mask the coordinator check.
    wait_for_database_fully_recovered(logger)
    processes = get_value_from_status_json(True, "cluster", "processes")
    targets = sorted(
        (p for p in processes.values() if p["address"] in addresses),
        key=lambda p: any(r["role"] == "storage" for r in p["roles"]),
    )[: len(addresses) // 2 + 1]
    assert len(targets) == len(addresses) // 2 + 1
    localities = ["locality_processid:" + p["locality"]["processid"] for p in targets]
    for failures in (localities, [targets[0]["address"], *localities[1:]]):
        # A young cluster may reject every failure for lack of storage teams.
        # Verify the coordinator check independently of that rejection.
        with tempfile.TemporaryDirectory() as trace_dir:
            result = subprocess.run(
                command_template + ["exclude failed no_wait " + " ".join(failures)],
                env={**fdbcli_env, "FDB_NETWORK_OPTION_TRACE_ENABLE": trace_dir},
                capture_output=True,
                text=True,
            )
            assert "It is unsafe to exclude" in result.stderr, result.stderr
            checks = []
            for name in trace_files(trace_dir, "trace."):
                with open(os.path.join(trace_dir, name)) as trace:
                    for line in trace:
                        if 'Type="ExclusionSafetyCheckFinish"' in line:
                            checks.append(ET.fromstring(line).attrib)
            assert checks and checks[-1]["CoordinatorCheck"] == "0", checks
            assert int(checks[-1]["NumExclusions"]) == len(targets), checks
        assert "no servers or localities excluded" in run_fdbcli_command("exclude")
    # auto change should go back to 1 coordinator
    run_fdbcli_command("coordinators", "auto")
    assert (
        len(get_value_from_status_json(True, "client", "coordinators", "coordinators"))
        == 1
    )
    wait_for_database_fully_recovered(logger)


@enable_logging(logging.DEBUG)
def exclude(logger):
    # get all processes' network addresses
    addresses = get_fdb_process_addresses(logger)
    logger.debug("Cluster processes: {}".format(" ".join(addresses)))
    # There should be no excluded process for now
    no_excluded_process_output = (
        "There are currently no servers or localities excluded from the database."
    )
    output1 = run_fdbcli_command("exclude")
    assert no_excluded_process_output in output1
    # randomly pick one and exclude the process
    excluded_address = random.choice(addresses)
    # If we see "not enough space" error, use FORCE option to proceed
    # this should be a safe operation as we do not need any storage space for the test
    force = False
    # sometimes we need to retry the exclude
    while True:
        logger.debug("Excluding process: {}".format(excluded_address))
        if force:
            error_message = run_fdbcli_command_and_get_error(
                "exclude", "FORCE", excluded_address
            )
        else:
            error_message = run_fdbcli_command_and_get_error(
                "exclude", excluded_address
            )
        if error_message == "WARNING: {} is a coordinator!".format(excluded_address):
            # exclude coordinator will print the warning, verify the randomly selected process is the coordinator
            coordinator_list = get_value_from_status_json(
                True, "client", "coordinators", "coordinators"
            )
            assert len(coordinator_list) == 1
            assert coordinator_list[0]["address"] == excluded_address
            break
        elif (
            "ERROR: This exclude may cause the total available space in the cluster to drop below 10%."
            in error_message
        ):
            # exclude the process may cause the available space not enough
            # use FORCE option to ignore it and proceed
            assert not force
            force = True
            logger.debug("Use FORCE option to exclude the process")
        elif not error_message:
            break
        else:
            logger.debug("Error message: {}\n".format(error_message))
        logger.debug("Retry exclude after 1 second")
        time.sleep(1)
    output2 = run_fdbcli_command("exclude")
    assert (
        "There are currently 1 servers or localities being excluded from the database"
        in output2
    )
    assert excluded_address in output2
    run_fdbcli_command("include", excluded_address)
    # check the include is successful
    output4 = run_fdbcli_command("exclude")
    assert no_excluded_process_output in output4
    wait_for_database_fully_recovered(logger)


# read the system key 'k', need to enable the option first


def read_system_key(k):
    output = run_fdbcli_command("option", "on", "READ_SYSTEM_KEYS;", "get", k)
    if "is" not in output:
        # key not present
        return None
    _, value = output.split(" is ")
    return value


@enable_logging()
def throttle(logger):
    # no throttled tags at the beginning
    no_throttle_tags_output = "There are no throttled tags"
    output = run_fdbcli_command("throttle", "list")
    logger.debug(output)
    assert output == no_throttle_tags_output
    # test 'throttle enable auto'
    run_fdbcli_command("throttle", "enable", "auto")
    # verify the change is applied by reading the system key
    # not an elegant way, may change later
    enable_flag = read_system_key("\\xff\\x02/throttledTags/autoThrottlingEnabled")
    assert enable_flag == "`1'"
    run_fdbcli_command("throttle", "disable", "auto")
    enable_flag = read_system_key("\\xff\\x02/throttledTags/autoThrottlingEnabled")
    # verify disabled
    assert enable_flag == "`0'"
    # TODO : test manual throttling, not easy to do now


def wait_for_database_fully_recovered(logger):
    # Database availability precedes full recovery and is not sufficient before tests that
    # make assertions about recovery generations.
    while True:
        status = json.loads(run_fdbcli_command("status", "json"))
        available = status["client"]["database_status"]["available"]
        recovery_state = status.get("cluster", {}).get("recovery_state", {}).get("name")
        if available and recovery_state == "fully_recovered":
            return
        logger.debug(
            "Database available: {}, recovery state: {}; wait for one second".format(
                available, recovery_state
            )
        )
        time.sleep(1)


@enable_logging()
def profile(logger):
    # profile list should return the same list as kill
    addresses = get_fdb_process_addresses(logger)
    output1 = run_fdbcli_command("profile", "list")
    assert output1.split("\n") == addresses
    # check default output
    default_profile_client_get_output = (
        "Client profiling rate is set to default and size limit is set to default."
    )
    output2 = run_fdbcli_command("profile", "client", "get")
    assert output2 == default_profile_client_get_output
    # set rate and size limit
    run_fdbcli_command("profile", "client", "set", "0.5", "1GB")
    time.sleep(1)  # global config can take some time to sync
    output3 = run_fdbcli_command("profile", "client", "get")
    logger.debug(output3)
    output3_list = output3.split(" ")
    assert float(output3_list[6]) == 0.5
    # size limit should be 1GB
    assert output3_list[-1] == "1000000000."
    # change back to default value and check
    run_fdbcli_command("profile", "client", "set", "default", "default")
    time.sleep(1)  # global config can take some time to sync
    assert (
        run_fdbcli_command("profile", "client", "get")
        == default_profile_client_get_output
    )


@enable_logging()
def test_available(logger):
    duration = 0  # seconds we already wait
    while (
        not get_value_from_status_json(False, "client", "database_status", "available")
        and duration < 10
    ):
        logger.debug("Sleep for 1 second to wait cluster recovery")
        time.sleep(1)
        duration += 1
    if duration >= 10:
        logger.debug(run_fdbcli_command("status", "json"))
        assert False


@enable_logging()
def triggerddteaminfolog(logger):
    # this command is straightforward and only has one code path
    output = run_fdbcli_command("triggerddteaminfolog")
    assert output == "Triggered team info logging in data distribution."


@enable_logging()
def idempotency_ids(logger):
    command = "idempotencyids status"
    output = run_fdbcli_command(command)
    logger.debug(command + " : " + output)
    json.loads(output)

    command = "idempotencyids clear 5"
    output = run_fdbcli_command(command)
    logger.debug(command + " : " + output)
    assert output == "Successfully cleared idempotency IDs.", output

    # Incorrect number of tokens
    command = "idempotencyids clear"
    output = run_fdbcli_command(command)
    logger.debug(command + " : " + output)
    assert output == "Usage: idempotencyids [status | clear <min_age_seconds>]", output

    # Incorrect number of tokens
    command = "idempotencyids"
    output = run_fdbcli_command(command)
    logger.debug(command + " : " + output)
    assert output == "Usage: idempotencyids [status | clear <min_age_seconds>]", output


def integer_options():
    process = subprocess.Popen(
        command_template[:-1],
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        env=fdbcli_env,
    )
    cmd_sequence = ["option on TIMEOUT 1000", "writemode on", "clear foo"]
    output, error_output = process.communicate(input="\n".join(cmd_sequence).encode())

    lines = output.decode().strip().split("\n")[-2:]
    assert lines[0] == "Option enabled for all transactions"
    assert lines[1].startswith("Committed")
    assert error_output == b""


def cdc_operator_commands():
    status = json.loads(run_fdbcli_command("cdc status json"))
    assert isinstance(status["read_version"], int)
    assert isinstance(status["admission_enabled"], bool)
    assert status["metadata_complete"] is True
    assert status["metadata_drained"] is True
    assert status["streams"] == []
    assert status["tags"] == []
    assert isinstance(status["proxies"], list)

    invalid_commands = [
        "cdc",
        "cdc list",
        "cdc status json extra",
        "cdc remove missing 1",
        'cdc remove "" 1 CONFIRM-DATA-LOSS',
        "cdc remove missing 0 CONFIRM-DATA-LOSS",
        "cdc remove missing -1 CONFIRM-DATA-LOSS",
        "cdc remove missing +1 CONFIRM-DATA-LOSS",
        "cdc remove missing 1x CONFIRM-DATA-LOSS",
        "cdc remove missing 18446744073709551616 CONFIRM-DATA-LOSS",
        "cdc remove missing 1 no",
    ]
    for command in invalid_commands:
        result = subprocess.run(
            command_template + [command], capture_output=True, env=fdbcli_env
        )
        assert result.returncode != 0, (command, result.stdout, result.stderr)

    result = subprocess.run(
        command_template
        + ["cdc remove missing 18446744073709551615 CONFIRM-DATA-LOSS"],
        capture_output=True,
        env=fdbcli_env,
    )
    assert result.returncode == 0, result.stderr
    assert b"already absent" in result.stdout, result.stdout
    assert b"Retired cleanup may still be pending" in result.stdout, result.stdout


def audit_status_arguments():
    invalid_commands = [
        "get_audit_status",
        "get_audit_status ha",
        "get_audit_status ha id",
        "get_audit_status ha progress",
        "get_audit_status ha phase",
    ]
    for command in invalid_commands:
        result = subprocess.run(
            command_template + [command], capture_output=True, env=fdbcli_env
        )
        assert result.returncode != 0, (command, result.stdout, result.stderr)
        assert result.stdout.startswith(b"Usage: get_audit_status "), (
            command,
            result.stdout,
            result.stderr,
        )

    for command in [
        "get_audit_status ha recent",
        "get_audit_status ha recent 0",
        "get_audit_status ha phase running",
        "get_audit_status ha phase running 0",
    ]:
        result = subprocess.run(
            command_template + [command], capture_output=True, env=fdbcli_env
        )
        assert result.returncode == 0, (command, result.stdout, result.stderr)


def client_threads_per_version_env_ignored():
    test_env = fdbcli_env.copy()
    test_env["FDB_NETWORK_OPTION_CLIENT_THREADS_PER_VERSION"] = "not_an_integer"
    process = subprocess.run(
        command_template + ["status minimal"],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        env=test_env,
    )
    assert process.returncode == 0
    assert (
        b"Environment variable network option could not be set"
        not in process.stderr
    )


def tls_address_suffix():
    # fdbcli shall prevent a non-TLS fdbcli run from connecting to an all-TLS cluster
    preamble = "eNW1yf1M:eNW1yf1M@"
    num_server_addrs = [1, 2, 5]
    err_output_server_tls = "ERROR: fdbcli is not configured with TLS, but all of the coordinators have TLS addresses."

    with tempfile.TemporaryDirectory() as tmpdir:
        cluster_fn = tmpdir + "/fdb.cluster"
        for num_server_addr in num_server_addrs:
            with open(cluster_fn, "w") as fp:
                fp.write(
                    preamble
                    + ",".join(
                        [
                            "127.0.0.1:{}:tls".format(4000 + addr_idx)
                            for addr_idx in range(num_server_addr)
                        ]
                    )
                )
                fp.close()
                fdbcli_process = subprocess.run(
                    command_template[:2] + [cluster_fn], capture_output=True
                )
                assert fdbcli_process.returncode != 0
                err_out = fdbcli_process.stderr.decode("utf8").strip()
                assert err_out == err_output_server_tls, f"unexpected output: {err_out}"


def read_audit_events(trace_dir, prefix="trace_audit."):
    events = []
    for name in trace_files(trace_dir, prefix):
        with open(os.path.join(trace_dir, name)) as f:
            for line in f:
                if name.endswith(".xml") and 'Type="FdbCliAudit"' in line:
                    events.append(ET.fromstring(line).attrib)
                elif name.endswith(".json") and '"Type": "FdbCliAudit"' in line:
                    events.append(json.loads(line))
    return events


def trace_files(d, prefix):
    return sorted(n for n in os.listdir(d) if n.startswith(prefix))


def ip_pid(trace_file):
    # <prefix>.<ip>.<pid>.<time>.<random>.<width>.<index>.xml, where <ip>.<pid> is Machine (<ip>:<pid>)
    return trace_file.split(".")[1:-5]


def run_fdbcli_audit(cwd, args, env, commands):
    return subprocess.run(
        command_template[:3] + args + ["--exec", commands],
        cwd=cwd,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        env={**fdbcli_env, **env},
    )


def cluster_description():
    with open(command_template[2]) as f:
        return f.read().strip().split("\n")[-1].split(":")[0]


@enable_logging()
def audit_log_dirs(logger):
    # Audit logging is set up like tracing: --audit-log, --audit-log-dir and FDB_CLI_AUDIT_LOG_ENABLE=<dir> work like
    # --log, --log-dir and FDB_NETWORK_OPTION_TRACE_ENABLE=<dir>, but separately. trace_audit.* files go to the
    # FDB_CLI_AUDIT_LOG_ENABLE value if it's set, else --audit-log-dir, and if that's empty, the trace directory, else
    # the current directory.
    dirs = {name: tempfile.mkdtemp() for name in ("cwd", "trace", "audit", "audit2")}
    trace, audit, audit2 = dirs["trace"], dirs["audit"], dirs["audit2"]
    TRACE_ENV, AUDIT_ENV = "FDB_NETWORK_OPTION_TRACE_ENABLE", "FDB_CLI_AUDIT_LOG_ENABLE"
    # args, env, where trace.* goes, where trace_audit.* goes (None for nowhere)
    cases = [
        ([], {}, None, None),
        # tracing alone doesn't audit
        (["--log"], {}, "cwd", None),
        (["--log", "--log-dir", trace], {}, "trace", None),
        ([], {TRACE_ENV: trace}, "trace", None),
        # audit logging alone doesn't trace
        (["--audit-log"], {}, None, "cwd"),
        ([], {AUDIT_ENV: ""}, None, "cwd"),
        ([], {AUDIT_ENV: audit}, None, "audit"),
        (["--audit-log", "--audit-log-dir", audit], {}, None, "audit"),
        # without an audit directory, audit files go next to the trace files
        (["--audit-log", "--log"], {}, "cwd", "cwd"),
        (["--audit-log", "--log", "--log-dir", trace], {}, "trace", "trace"),
        (["--audit-log"], {TRACE_ENV: trace}, "trace", "trace"),
        (["--log", "--log-dir", trace], {AUDIT_ENV: ""}, "trace", "trace"),
        # an audit directory overrides that, and doesn't move the trace files
        (["--log", "--log-dir", trace], {AUDIT_ENV: audit}, "trace", "audit"),
        ([], {TRACE_ENV: trace, AUDIT_ENV: audit}, "trace", "audit"),
        (["--audit-log", "--audit-log-dir", audit, "--log", "--log-dir", trace], {}, "trace", "audit"),
        # --audit-log with the env var: the env var's directory is the only one given
        (["--audit-log"], {AUDIT_ENV: audit}, None, "audit"),
        # the env var wins over --audit-log-dir, even when empty...
        (["--audit-log", "--audit-log-dir", audit], {AUDIT_ENV: audit2}, None, "audit2"),
        (["--audit-log-dir", audit], {AUDIT_ENV: audit2}, None, "audit2"),
        (["--audit-log-dir", audit], {AUDIT_ENV: ""}, None, "cwd"),
        # ...the same way FDB_NETWORK_OPTION_TRACE_ENABLE wins over --log-dir
        (["--log", "--log-dir", trace], {TRACE_ENV: audit2}, "audit2", None),
        (["--log", "--log-dir", trace], {TRACE_ENV: ""}, "cwd", None),
    ]
    for args, env, trace_at, audit_at in cases:
        shown = " ".join(["{}={}".format(k, v) for k, v in env.items()] + ["fdbcli"] + args)
        for name, d in dirs.items():
            shown = shown.replace(d, name)
        process = run_fdbcli_audit(dirs["cwd"], args, env, "get audit_a")
        assert process.returncode == 0, (shown, process.stderr)
        for name, d in dirs.items():
            assert bool(trace_files(d, "trace.")) == (name == trace_at), (shown, name, os.listdir(d))
            assert bool(trace_files(d, "trace_audit.")) == (name == audit_at), (shown, name, os.listdir(d))
            # audit events only go to trace_audit.* files
            assert read_audit_events(d, "trace.") == [], shown
            assert len(read_audit_events(d)) == (name == audit_at), shown
        if audit_at:
            # the audit file names Machine, same as fdbcli's trace file
            audit_file = trace_files(dirs[audit_at], "trace_audit.")[0]
            machine = read_audit_events(dirs[audit_at])[0]["Machine"]
            assert ip_pid(audit_file) == machine.replace(":", ".").split("."), (shown, audit_file, machine)
            if trace_at:
                # with the external client, its own trace.* files are there too, named by an identifier
                main_files = trace_files(dirs[trace_at], "trace.")
                assert ip_pid(audit_file) in [ip_pid(f) for f in main_files], (shown, main_files, audit_file)
        logger.debug("{} -> trace.* in {}, trace_audit.* in {}".format(shown, trace_at, audit_at))
        for d in dirs.values():
            for name in os.listdir(d):
                os.remove(os.path.join(d, name))
    for d in dirs.values():
        shutil.rmtree(d)


@enable_logging()
def audit_log_errors(logger):
    cwd = tempfile.mkdtemp()
    missing, not_a_dir = os.path.join(cwd, "missing"), os.path.join(cwd, "file")
    open(not_a_dir, "w").close()
    # --audit-log-dir without audit logging is an error, unlike --log-dir without --log, so reads don't go unaudited
    for args in (["--audit-log-dir", cwd], ["--audit-log-dir", cwd, "--log"]):
        process = run_fdbcli_audit(cwd, args, {}, "get audit_a")
        logger.debug("{} -> exit {}".format(args, process.returncode))
        assert process.returncode == 1, (args, process.returncode)
        assert b"--audit-log-dir requires audit logging to be enabled" in process.stderr, process.stderr
    # An audit directory that can't be written to aborts instead of running unaudited
    bad = [
        (["--audit-log", "--audit-log-dir", missing], {}, missing),
        (["--audit-log", "--audit-log-dir", not_a_dir], {}, not_a_dir),
        ([], {"FDB_CLI_AUDIT_LOG_ENABLE": missing}, missing),
        # the value is a directory, not a flag
        ([], {"FDB_CLI_AUDIT_LOG_ENABLE": "1"}, "1"),
        # the trace directory it falls back to is checked too
        (["--audit-log", "--log", "--log-dir", missing], {}, missing),
    ]
    if os.geteuid() != 0:  # root can write to any directory
        read_only = tempfile.mkdtemp()
        os.chmod(read_only, 0o555)
        bad.append((["--audit-log", "--audit-log-dir", read_only], {}, read_only))
    for args, env, d in bad:
        process = run_fdbcli_audit(cwd, args, env, "get audit_a")
        logger.debug("{} {} -> exit {}".format(env, args, process.returncode))
        assert process.returncode == -signal.SIGABRT, (args, env, process.returncode)
        expected = "ERROR: audit log directory `{}' does not exist or is not writable".format(d)
        assert expected.encode() in process.stderr, (args, env, process.stderr)
        assert trace_files(cwd, "trace_audit.") == [], (args, env)
    shutil.rmtree(cwd)


@enable_logging()
def audit_log_format(logger):
    # --trace-format and --log-group apply to trace_audit.* files too, with or without --log
    for log_args in ([], ["--log"]):
        cwd = tempfile.mkdtemp()
        args = ["--audit-log", "--trace-format", "json", "--log-group", "audit_group"] + log_args
        process = run_fdbcli_audit(cwd, args, {}, "get audit_a")
        assert process.returncode == 0, process.stderr
        names = os.listdir(cwd)
        logger.debug("{} -> {}".format(args, sorted(names)))
        assert trace_files(cwd, "trace_audit.") and all(n.endswith(".json") for n in names), names
        assert bool(trace_files(cwd, "trace.")) == bool(log_args), names
        assert [e["LogGroup"] for e in read_audit_events(cwd)] == ["audit_group"]
        shutil.rmtree(cwd)
    # without them it's xml and the default log group
    cwd = tempfile.mkdtemp()
    process = run_fdbcli_audit(cwd, ["--audit-log"], {}, "get audit_a")
    assert process.returncode == 0, process.stderr
    assert all(n.endswith(".xml") for n in os.listdir(cwd)), os.listdir(cwd)
    assert [e["LogGroup"] for e in read_audit_events(cwd)] == ["default"]
    shutil.rmtree(cwd)


@enable_logging()
def audit_log_values(logger):
    # mode -> expected Value for a user key and a system key. No mode means the default, system.
    expected = {
        None: [None, "1"],
        "none": [None, None],
        "system": [None, "1"],
        "all": ["1", "1"],
    }
    for mode, values in expected.items():
        log_dir = tempfile.mkdtemp()
        mode_args = [] if mode is None else ["--audit-log-values", mode]
        process = run_fdbcli_audit(
            log_dir,
            ["--log", "--log-dir", log_dir, "--audit-log"] + mode_args,
            {},
            "option on READ_SYSTEM_KEYS; get audit_a; get \\xff\\x02/audit_a",
        )
        assert process.returncode == 0, process.stderr
        events = read_audit_events(log_dir)
        logger.debug("mode={} values={}".format(mode, [e.get("Value") for e in events]))
        assert [e.get("Value") for e in events] == values, (mode, events)
        shutil.rmtree(log_dir)

    process = run_fdbcli_audit(None, ["--audit-log", "--audit-log-values", "bogus"], {}, "get audit_a")
    assert process.returncode == 1
    assert b"invalid --audit-log-values" in process.stderr

    # without audit logging it does nothing
    cwd = tempfile.mkdtemp()
    process = run_fdbcli_audit(cwd, ["--log", "--audit-log-values", "all"], {}, "get audit_a")
    assert process.returncode == 0, process.stderr
    assert trace_files(cwd, "trace_audit.") == [], os.listdir(cwd)
    shutil.rmtree(cwd)


@enable_logging()
def audit_log_commands(logger):
    log_dir = tempfile.mkdtemp()
    args = ["--log", "--log-dir", log_dir, "--audit-log"]
    reads, expected, group_sizes = ["option on READ_SYSTEM_KEYS"], [], []
    for prefix, a, b in [("", None, None), ("\\xff\\x02/", "1", "2")]:
        k = lambda name: prefix + name
        reads += [
            "get " + k("audit_a"),
            "get " + k("audit_missing"),
            "getrange {} {}".format(k("audit_a"), k("audit_b")),
            "getrange {} {}".format(k("audit_"), k("audit_z")),
            "getrange {} {}".format(k("audit_x"), k("audit_y")),
            "getrangekeys {} {}".format(k("audit_a"), k("audit_b")),
            "getrangekeys {} {}".format(k("audit_"), k("audit_z")),
            "getall " + k("audit_a"),
            "getall " + k("audit_missing"),
        ]
        expected += [
            ("get", k("audit_a"), a),
            ("getrange", k("audit_a"), a),
            ("getrange", k("audit_a"), a),
            ("getrange", k("audit_b"), b),
            ("getrangekeys", k("audit_a"), None),
            ("getrangekeys", k("audit_a"), None),
            ("getrangekeys", k("audit_b"), None),
            ("getall", k("audit_a"), a),
        ]
        # missing keys and the empty range log nothing
        group_sizes += [1, 1, 2, 1, 2, 1]

    process = run_fdbcli_audit(log_dir, args, {}, "; ".join(reads))
    assert process.returncode == 0, process.stderr
    events = read_audit_events(log_dir)
    fields = ["Command", "AuditID", "Cluster", "IPAddress", "Key", "Value", "StorageServer"]
    for e in events:
        logger.debug(" ".join('{}="{}"'.format(f, e[f]) for f in fields if f in e))
    assert [(e["Command"], e["Key"], e.get("Value")) for e in events] == expected
    assert [len(list(g)) for _, g in itertools.groupby(e["AuditID"] for e in events)] == group_sizes
    assert all(e["Cluster"] == cluster_description() for e in events)
    # IPAddress is the IP part of Machine, which is "<ip>:<pid>" (IPv6 in brackets)
    assert all(e["IPAddress"] == e["Machine"].rsplit(":", 1)[0].strip("[]") for e in events), events
    assert all(("StorageServer" in e) == (e["Command"] == "getall") for e in events)
    shutil.rmtree(log_dir)

    # A read that fails exits with the usual error, not a crash, and logs nothing
    log_dir = tempfile.mkdtemp()
    args = ["--log", "--log-dir", log_dir, "--audit-log"]
    process = run_fdbcli_audit(log_dir, args, {}, "get \\xff\\x02/audit_a")
    assert process.returncode == 1, process.returncode
    assert read_audit_events(log_dir) == []
    shutil.rmtree(log_dir)


@enable_logging()
def audit_log_cluster(logger):
    # Cluster is read when logging, so it follows a description change made mid-session
    description = cluster_description()
    log_dir = tempfile.mkdtemp()
    process = run_fdbcli_audit(
        log_dir,
        ["--log", "--log-dir", log_dir, "--audit-log"],
        {},
        "get audit_a; coordinators description=audit_renamed; sleep 5; get audit_a; "
        "coordinators description=" + description,
    )
    assert process.returncode == 0, process.stderr
    clusters = [e["Cluster"] for e in read_audit_events(log_dir)]
    logger.debug("clusters={}".format(clusters))
    assert clusters == [description, "audit_renamed"], clusters
    shutil.rmtree(log_dir)


def set_audit_keys():
    # A setup commit can come back commit_unknown_result (1021) when the cluster is busy, which left a key unset
    # in CI. The sets are idempotent, so write and read back until all the keys are there.
    keys = [("audit_a", "1"), ("audit_b", "2"), ("\\xff\\x02/audit_a", "1"), ("\\xff\\x02/audit_b", "2")]
    for _ in range(10):
        run_fdbcli_command("writemode on; option on ACCESS_SYSTEM_KEYS;", "; ".join("set %s %s" % kv for kv in keys))
        output = run_fdbcli_command("option on READ_SYSTEM_KEYS;", "; ".join("get " + k for k, _ in keys))
        if output.count("' is `") == len(keys):
            return
        time.sleep(1)
    assert False, "couldn't set up the audit test keys: " + output


def audit_log():
    set_audit_keys()
    audit_log_dirs()
    audit_log_errors()
    audit_log_format()
    audit_log_values()
    audit_log_commands()
    audit_log_cluster()
    run_fdbcli_command(
        "writemode on; clear audit_a; clear audit_b; option on ACCESS_SYSTEM_KEYS;",
        "clear \\xff\\x02/audit_a; clear \\xff\\x02/audit_b",
    )


if __name__ == "__main__":
    parser = ArgumentParser(
        formatter_class=RawDescriptionHelpFormatter,
        description="""
    The test calls fdbcli commands through fdbcli --exec "<command>" interactively using subprocess.
    The outputs from fdbcli are returned and compared to predefined results.
    Consequently, changing fdbcli outputs or breaking any commands will cause the test to fail.
    Commands that are easy to test will run against a single process cluster.
    For complex commands like exclude, they will run against a cluster with multiple(current set to 5) processes.
    If external_client_library is given, we will disable the local client and use the external client to run fdbcli.
    """,
    )
    parser.add_argument(
        "build_dir", metavar="BUILD_DIRECTORY", help="FDB build directory"
    )
    parser.add_argument("cluster_file", metavar="CLUSTER_FILE", help="FDB cluster file")
    parser.add_argument(
        "process_number",
        nargs="?",
        metavar="PROCESS_NUMBER",
        help="Number of fdb processes",
        type=int,
        default=1,
    )
    parser.add_argument(
        "--external-client-library",
        "-e",
        metavar="EXTERNAL_CLIENT_LIBRARY_PATH",
        help="External client library path",
    )
    args = parser.parse_args()

    # keep current environment variables
    fdbcli_env = os.environ.copy()
    # set external client library if provided
    if args.external_client_library:
        # disable local client and use the external client library
        fdbcli_env["FDB_NETWORK_OPTION_DISABLE_LOCAL_CLIENT"] = ""
        fdbcli_env[
            "FDB_NETWORK_OPTION_EXTERNAL_CLIENT_LIBRARY"
        ] = args.external_client_library

    # shell command template
    command_template = [
        args.build_dir + "/bin/fdbcli",
        "-C",
        args.cluster_file,
        "--exec",
    ]
    # tests for fdbcli commands
    # assertions will fail if fdbcli does not work as expected
    test_available()
    if args.process_number == 1:
        # TODO: disable for now, the change can cause the database unavailable
        # advanceversion()
        consistencycheck()
        datadistribution()
        rangeconfig_coalesces_first_boundary()
        expensive_data_check_empty_all()
        kill()
        lockAndUnlock()
        exclude_on_locked_database()
        maintenance()
        profile()
        # TODO: re-enable once stable
        # suspend()
        transaction()
        clearrange_prefix()
        # TODO: re-enable once stable
        # throttle()
        triggerddteaminfolog()
        versionepoch()
        integer_options()
        tls_address_suffix()
        status_json_file_region_failover_message()
        status_json_file_missing_data_remote_region_message()
        idempotency_ids()
        cdc_operator_commands()
        audit_status_arguments()
        client_threads_per_version_env_ignored()
        audit_log()
    else:
        assert args.process_number > 1, "Process number should be positive"
        coordinators()
        exclude()
        status_excluded_processes_message()
        killall()
        # TODO: fix the failure where one process is not available after setclass call
        # setclass()
