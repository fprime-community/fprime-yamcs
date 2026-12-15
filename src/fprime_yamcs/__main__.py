""" F Prime YAMCS

This script is designed to replace fprime-gds with a YAMCS based GDS. It will start YAMCS with the F Prime Event
Processor.

@author LeStarch

Copyright 2026 LeStarch

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
"""
import atexit
import copy
import fnmatch
import os
import json
import shutil
import signal
import subprocess
import sys
import tempfile
import threading
import time
import urllib.error
import urllib.request
import webbrowser

import yaml

from importlib.resources import files
from typing import Any, Dict, List, Optional, Tuple
from pathlib import Path

from fprime_gds.executables.cli import ConfigDrivenParser, DictionaryParser, BinaryDeployment, LogDeployParser, ParserBase, PluginArgumentParser
from fprime_gds.executables.apps import CustomDataHandlers, GdsStandardApp
from fprime_gds.executables.run_deployment import BASE_MODULE_ARGUMENTS, app_connection, launch_app, launch_plugin, launch_process
from fprime_gds.plugin.system import Plugins

from fprime_gds.common.communication.bridge import DEFAULT_COMMUNICATION, DEFAULT_FRAMING
from fprime_gds.executables.comm_bridge import GROUND_ADAPTER as BRIDGE_GROUND_ADAPTER

from fprime_yamcs.java import (
    JavaResolutionException,
    build_classpath,
    discovered_plugin_jars,
    discovered_web_extension_dirs,
    expand_jar_arguments,
    find_java,
    yamcs_launch_command,
)

# AES-256 key length required by YAMCS's SecurityAssociationAes256Gcm128 and F Prime's Svc.Ccsds.AesGcm* components
SDLS_AES_256_KEY_SIZE = 32
SDLS_AES_256_GCM_FACTORY = "org.yamcs.security.sdls.SecurityAssociationAes256Gcm128Factory"

# Communication adapters whose deployments exchange UDP datagrams with YAMCS directly, needing no bridge
DIRECT_COMMUNICATION_SELECTIONS = {"udp", "none"}
# The bridge's own YAMCS-side adapter; its options are supplied by comm_bridge_arguments, not forwarded
BRIDGE_GROUND_SELECTION = BRIDGE_GROUND_ADAPTER.get_name()
BRIDGE_GROUND_OPTION_PREFIX = f"--{BRIDGE_GROUND_SELECTION}-"

# The bridge only takes the communication adapter from the launcher; framing is fixed to the bridge default
BRIDGE_PLUGIN_CATEGORIES = ["communication"]
# Start-up plugins launched alongside YAMCS, as fprime-gds launches them
GDS_PLUGIN_CATEGORIES = ["gds_app", "gds_function"]
LAUNCHER_PLUGIN_CATEGORIES = BRIDGE_PLUGIN_CATEGORIES + GDS_PLUGIN_CATEGORIES

# fprime-gds plugin category and selection backing the standard GDS pipeline of the plugins with YAMCS
DATA_TRANSPORT_CATEGORY = "data_transport"
YAMCS_DATA_TRANSPORT = "yamcs"
YAMCS_READY_POLL_SECONDS = 1
YAMCS_READY_TIMEOUT_SECONDS = 120


def sdls_encryption_config(key_file: Path, spi: int) -> Dict[str, Any]:
    """ Build the YAMCS SDLS security association configuration for a TM or TC frame link

    F Prime's Svc.Ccsds.AesGcmEncryptor uses a random IV per frame rather than a counter, so anti-replay
    sequence-number verification is left disabled (the YAMCS default).

    Args:
        key_file: Path to the 32-byte AES-256 key shared with the deployment
        spi: SDLS security parameter index of the security association
    Returns:
        A single "encryption" list entry for a org.yamcs.tctm.ccsds.*FrameLink
    """
    return {
        "spi": spi,
        "class": SDLS_AES_256_GCM_FACTORY,
        "args": {"keyFile": str(key_file.absolute())},
    }


class YamcsPluginArgumentParser(PluginArgumentParser):
    """Plugin parser defaulting to the bridge's TCP server, as fprime-gds serves TCP deployments"""

    FPRIME_CHOICES = {**PluginArgumentParser.FPRIME_CHOICES, "communication": DEFAULT_COMMUNICATION}


def needs_comm_bridge(communication_selection: str) -> bool:
    """ Determine if the selected communication adapter must be bridged to the YAMCS UDP links

    Args:
        communication_selection: name of the selected communication plugin (e.g. "ip", "uart", "udp")
    Returns:
        True when fprime-comm-bridge must be started to bridge the adapter to YAMCS
    """
    return communication_selection not in DIRECT_COMMUNICATION_SELECTIONS


def check_comm_bridge_ports(parsed_args):
    """ Reject an ip adapter bound to a port one of the YAMCS UDP links already occupies

    The ip adapter binds both TCP and UDP on --ip-port, so sharing a port with a YAMCS UDP link would leave one of
    the two unable to bind.

    Args:
        parsed_args: parsed argument namespace
    """
    if parsed_args.communication_selection != "ip":
        return
    yamcs_ports = {
        "--udp-downlink-port": parsed_args.udp_downlink_port,
        "--udp-uplink-port": parsed_args.udp_uplink_port,
        "--udp-tm-inject-port": parsed_args.udp_tm_inject_port,
    }
    for flag, port in yamcs_ports.items():
        if port == parsed_args.port:
            raise Exception(f"[ERROR] --ip-port {port} collides with YAMCS {flag}. Choose a different --ip-port.")


def without_options(arguments: List[str], prefix: str) -> List[str]:
    """ Remove every option starting with `prefix`, along with its values, from a reproduced argument list

    Args:
        arguments: argument list of options each followed by zero or more values
        prefix: option prefix to remove (e.g. "--udp-fast-")
    Returns:
        argument list without the matching options and their values
    """
    kept = []
    skipping = False
    for argument in arguments:
        if argument.startswith("--"):
            skipping = argument.startswith(prefix)
        if not skipping:
            kept.append(argument)
    return kept


def check_communication_selection(communication_selection: str):
    """ Reject the bridge's own ground-side adapter as the flight-side communication selection

    Args:
        communication_selection: name of the selected communication plugin
    """
    if communication_selection == BRIDGE_GROUND_SELECTION:
        raise Exception(
            f"[ERROR] '{BRIDGE_GROUND_SELECTION}' is the YAMCS-side adapter of fprime-comm-bridge. Select 'udp' for a "
            "UDP deployment, or another adapter (e.g. tcp-fast-server, uart) to bridge to YAMCS."
        )


def comm_bridge_arguments(parsed_args) -> List[str]:
    """ Build the fprime-comm-bridge command line arguments matching the launcher's arguments

    Reproduces the communication plugin selection and options as supplied to the launcher, selects the TM frame
    aggregating framer fed by the launcher's dictionary (frame size and spacecraft ID), and points the bridge's
    `udp-fast` ground adapter at the configured YAMCS TM (downlink) and TC (uplink) UDP ports on loopback.

    Args:
        parsed_args: parsed argument namespace
    Returns:
        argument list for fprime-comm-bridge
    """
    communication_arguments = without_options(
        PluginArgumentParser(Plugins(BRIDGE_PLUGIN_CATEGORIES)).reproduce_cli_args(parsed_args),
        BRIDGE_GROUND_OPTION_PREFIX,
    )
    return communication_arguments + [
        "--framing-selection", DEFAULT_FRAMING, "--dictionary", str(Path(parsed_args.dictionary).resolve()),
        "--udp-fast-address", "127.0.0.1", "--udp-fast-send-port", str(parsed_args.udp_downlink_port),
        "--udp-fast-bind-address", "127.0.0.1", "--udp-fast-recv-port", str(parsed_args.udp_uplink_port),
    ]


def launch_comm_bridge(parsed_args):
    """ Launch fprime-comm-bridge bridging the selected communication adapter to the YAMCS UDP links

    Args:
        parsed_args: parsed argument namespace
    Return:
        launched process
    """
    bridge_cmd = BASE_MODULE_ARGUMENTS + ["fprime_gds.executables.comm_bridge"] + comm_bridge_arguments(parsed_args)
    return launch_process(
        bridge_cmd,
        name=f"fprime-comm-bridge[{parsed_args.communication_selection}]",
        launch_time=1,
    )


class YamcsParser(ParserBase):
    """Parser for YAMCS specific arguments"""

    DESCRIPTION = "YAMCS settings for use with F Prime"

    def get_arguments(self) -> Dict[Tuple[str, ...], Dict[str, Any]]:
        """Arguments to handle deployments"""
        return {
            ("-g", "--gui"): {
                "choices": ["none", "html"],
                "dest": "gui",
                "type": str,
                "default": "html",
                "help": "Set the desired GUI system for running the deployment. [default: %(default)s]",
            },
            ("--skip-browser-open",): {
                "dest": "browser_auto_open",
                "action": "store_false",
                "help": "Run YAMCS without auto-launching the default web browser",
            },
            ("--yamcs-config-dir",): {
                "action": "store",
                "default": Path(__file__).resolve().parent / "yamcs" / "src" / "main" / "yamcs",
                "type": Path,
                "help": "Specify the YAMCS configuration directory. Default: %(default)s",
            },
            ("--yamcs-data-dir",): {
                "action": "store",
                "default": Path(os.getcwd()).joinpath("yamcs-data"),
                "type": Path,
                "help": "Specify the YAMCS data directory. Default: %(default)s",
            },
            ("--yamcs-events-instance",): {
                "action": "store",
                "default": None,
                "type": Path,
                "help": "Specify the YAMCS instance to use for fprime-events",
            },
            ("--yamcs-realtime-only-channels",): {
                "action": "store",
                "nargs": "+",
                "default": [],
                "metavar": "CHANNEL",
                "help": "Telemetry channel names (fnmatch globs allowed, e.g. 'Deployment.camera.FrameOut*') kept "
                        "realtime-only: their packets are not recorded and never enter the parameter archive.",
            },
            ("--yamcs-web-extension-dirs",): {
                "action": "store",
                "nargs": "+",
                "default": [],
                "type": Path,
                "metavar": "DIR",
                "help": "Directories containing yamcs-web extensions. Every .js file in a directory is "
                        "loaded as a module script by the YAMCS web interface. Extensions shipped by "
                        "installed pip packages (fprime_yamcs.web_extensions entry points) are added "
                        "automatically.",
            },
            ("--yamcs-plugin-jars",): {
                "action": "store",
                "nargs": "+",
                "default": [],
                "type": Path,
                "metavar": "JAR_OR_DIR",
                "help": "Extra YAMCS plugin jars (or directories of jars) appended to the YAMCS "
                        "classpath. Plugin jars shipped by installed pip packages "
                        "(fprime_yamcs.plugin_jars entry points) are added automatically.",
            },
            ("--udp-uplink-port", ): {
                "action": "store",
                "default": 50001,
                "type": int,
                "help": "Specify the UDP port for uplink (TC) communication with YAMCS. Default: %(default)s",
            },
            ("--udp-downlink-port", ): {
                "action": "store",
                "default": 50000,
                "type": int,
                "help": "Specify the UDP port for downlink (TM) communication with YAMCS. Default: %(default)s",
            },
            ("--udp-tm-inject-port", ): {
                "action": "store",
                "default": 50002,
                "type": int,
                "help": "Specify the UDP port for re-injecting split telemetry channel packets into YAMCS. "
                        "Default: %(default)s",
            },
            ("--yamcs-sdls-key-file",): {
                "action": "store",
                "default": None,
                "type": Path,
                "metavar": "FILE",
                "help": "32-byte AES-256 key file shared with the deployment's Svc.Ccsds.SdlsFileKeyManager. When set, "
                        "YAMCS decrypts TM and encrypts TC with SDLS AES-256-GCM (Svc.Ccsds.AesGcmEncryptor/Decryptor). "
                        "Configures YAMCS only; pass the deployment its key via --application-arguments. "
                        "Default: SDLS disabled (clear-text frames).",
            },
            ("--yamcs-sdls-spi",): {
                "action": "store",
                "default": 1,
                "type": int,
                "help": "SDLS security parameter index (SA) used for TM and TC. Must match the deployment's SdlsSaRouter "
                        "map entry for the AES-GCM encryptor/decryptor. Default: %(default)s",
            },
            ("--yamcs-cfdp-local-entity-id",): {
                "action": "store",
                "default": None,
                "type": int,
                "metavar": "ID",
                "help": "CFDP entity id of YAMCS (the ground). Default: the configuration's value (100, F Prime's "
                        "CfdpManager FileInDefaultDestEntityId).",
            },
            ("--yamcs-cfdp-remote-entity-id",): {
                "action": "store",
                "default": None,
                "type": int,
                "metavar": "ID",
                "help": "CFDP entity id of the deployment's Svc.Ccsds.CfdpManager (its LocalEid parameter). "
                        "Default: the configuration's value (42, F Prime's default).",
            },
            ("--yamcs-cfdp-entity-id-length",): {
                "action": "store",
                "default": None,
                "type": int,
                "choices": [1, 2, 4, 8],
                "help": "Size in bytes of CFDP entity ids (F Prime Cfdp.EntityId). "
                        "Default: the configuration's value (4, U32).",
            },
            ("--yamcs-cfdp-sequence-length",): {
                "action": "store",
                "default": None,
                "type": int,
                "choices": [1, 2, 4, 8],
                "help": "Size in bytes of CFDP transaction sequence numbers (F Prime Cfdp.TransactionSeq). "
                        "Default: the configuration's value (4, U32).",
            },
            ("--yamcs-cfdp-bucket",): {
                "action": "store",
                "default": None,
                "metavar": "BUCKET",
                "help": "YAMCS bucket that receives CFDP downlinked files. Default: the configuration's value (cfdpDown).",
            },
        }

    def handle_arguments(self, args, **kwargs):
        """Handle arguments as parsed"""
        if args.yamcs_config_dir is not None and not args.yamcs_config_dir.is_dir():
            raise Exception(f"[ERROR] YAMCS config {args.yamcs_config_dir} is not a directory.")
        # User-supplied extension dirs fail fast; auto-discovered ones are skipped with a
        # warning so an installed package cannot render the launcher unable to start
        for extension_dir in args.yamcs_web_extension_dirs:
            if not extension_dir.is_dir():
                raise Exception(f"[ERROR] YAMCS web extension {extension_dir} is not a directory.")
            resolved = str(extension_dir.absolute())
            if "," in resolved or any(character.isspace() for character in resolved):
                raise Exception(f"[ERROR] YAMCS web extension path may not contain commas or whitespace: {resolved}")
        discovered = []
        for extension_dir in discovered_web_extension_dirs():
            resolved = str(extension_dir.absolute())
            if "," in resolved or any(character.isspace() for character in resolved):
                print(f"[WARNING] Skipping discovered web extension (comma/whitespace in path): {resolved}",
                      file=sys.stderr)
                continue
            discovered.append(extension_dir)
        args.yamcs_web_extension_dirs = list(args.yamcs_web_extension_dirs) + discovered
        for plugin_jar in args.yamcs_plugin_jars:
            if not plugin_jar.exists():
                raise Exception(f"[ERROR] YAMCS plugin jar {plugin_jar} does not exist.")
            if plugin_jar.is_dir() and not sorted(plugin_jar.glob("*.jar")):
                print(f"[WARNING] YAMCS plugin jar directory {plugin_jar} contains no *.jar files.",
                      file=sys.stderr)
        if args.yamcs_sdls_key_file is not None:
            if not args.yamcs_sdls_key_file.is_file():
                raise Exception(f"[ERROR] SDLS key file {args.yamcs_sdls_key_file} is not a file.")
            key_size = args.yamcs_sdls_key_file.stat().st_size
            if key_size != SDLS_AES_256_KEY_SIZE:
                raise Exception(f"[ERROR] SDLS key file {args.yamcs_sdls_key_file} is {key_size} bytes; "
                                f"AES-256-GCM requires exactly {SDLS_AES_256_KEY_SIZE} bytes.")
            if not 0 < args.yamcs_sdls_spi <= 0xFFFF:
                raise Exception(f"[ERROR] SDLS SPI {args.yamcs_sdls_spi} must be in the range 1-65535.")
        return args

def yamcs_instances(config_directory: Path) -> List[str]:
    """ Load the YAMCS instance names from the configuration directory

    This reads instance configurations from "etc/yamcs.yml" under the supplied configuration directory and extracts the
    instance names from the instance list.

    Args:
        config_directory: The YAMCS configuration directory to search for instance configurations
    Returns:
        A list of YAMCS instance names found in the configuration directory
    """
    yamcs_yaml =  config_directory / "etc" / "yamcs.yaml"
    if not yamcs_yaml.is_file():
        raise Exception(f"YAMCS configuration {yamcs_yaml} not found.")
    try:
        with yamcs_yaml.open() as f:
            instance_config = yaml.safe_load(f)
    except Exception as exc:
        raise Exception(f"Failed to read YAMCS configuration {yamcs_yaml}: {exc}")
    try:
        return instance_config["instances"]
    except KeyError:
        raise Exception(f"No instances found in YAMCS configuration {yamcs_yaml}")


def xtce_mdb_location(config_directory: Path, instances: List[str]) -> Tuple[Path, str]:
    """ Load the YAMCS XTCE MDB location from the instance configuration

    YAMCS allows multiple instances with multiple MDBs. This function looks for the first MDB instance of type "xtce"
    and a file argument that ends with "fprime.xtce.xml". This is the XTCE XML that should be updated from the F Prime
    dictionary.

    This reads instance configurations from "etc/yamcs.*.yml"

    Args:
        config_directory: The YAMCS configuration directory to search for instance configurations
        instances: A list of YAMCS instance names to consider
    Returns:
        The path to the XTCE MDB file to update and the instance it was found in
    """
    # Read the instance file to find the MDB location
    for instance in instances:
        instance_path = config_directory / "etc" / f"yamcs.{instance}.yaml"
        if not instance_path.is_file():
            print(f"[WARNING] YAMCS instance configuration {instance_path} not found. Skipping.",
                  file=sys.stderr)
            continue
        try:
            with instance_path.open() as f:
                instance_config = yaml.safe_load(f)
        except Exception as exc:
            print(f"[WARNING] Failed to read YAMCS instance configuration {instance_path}: {exc}",
                  file=sys.stderr)
            continue
        for mdb in instance_config.get("mdb", {}):
            mdb_type = mdb.get("type", None)
            file_path = mdb.get("args", {}).get("file", None)
            if mdb_type != "xtce" or file_path is None or not file_path.endswith("fprime.xtce.xml"):
                print(f"[WARNING] Skipping non-fprime '{mdb_type}' MDB in {instance_path}",
                      file=sys.stderr)
                continue
            return config_directory / file_path, instance
    else:
        raise Exception(f"No valid YAMCS instance found in {config_directory / 'etc'}")

def get_dictionary_constant(dictionary: Path, name: str):
    """ Get a constant's value from the F Prime dictionary

    Args:
        dictionary: The path to the F Prime dictionary file
        name: Qualified name of the constant to look up
    Returns:
        the value of the requested constant
    """
    with open(str(dictionary)) as f:
        constants_data = json.load(f).get("constants", [])
    for constant in constants_data:
        if constant.get("qualifiedName") == name:
            return constant["value"]
    raise ValueError(f"Required constant {name} not found in dictionary")


def get_channel_ids(dictionary: Path, channel_patterns: List[str]) -> List[int]:
    """ Resolve telemetry channel name patterns to channel ids

    Matches each supplied pattern (fnmatch glob) against the qualified telemetry channel names in the F Prime
    dictionary and returns the ids of all matching channels.

    Args:
        dictionary: The path to the F Prime dictionary file
        channel_patterns: A list of channel name patterns (fnmatch globs)
    Returns:
        A sorted list of matching telemetry channel ids
    """
    with open(str(dictionary)) as f:
        channels = json.load(f).get("telemetryChannels", [])
    channel_ids = set()
    for pattern in channel_patterns:
        matches = [channel["id"] for channel in channels if fnmatch.fnmatchcase(channel["name"], pattern)]
        if not matches:
            raise ValueError(f"Realtime-only channel pattern '{pattern}' matched no telemetry channels")
        channel_ids.update(matches)
    return sorted(channel_ids)


def get_packet_ids(dictionary: Path, channel_patterns: List[str]) -> List[int]:
    """ Resolve telemetry channel name patterns to packetized-telemetry packet ids

    Deployments using Svc.TlmPacketizer downlink telemetry as packets (APID 4) rather than
    individual channel samples (APID 1). Any packet containing a channel that matches one of
    the supplied patterns is treated as realtime-only.

    Args:
        dictionary: The path to the F Prime dictionary file
        channel_patterns: A list of channel name patterns (fnmatch globs)
    Returns:
        A sorted list of packet ids whose member channels match any pattern
    """
    with open(str(dictionary)) as f:
        packet_sets = json.load(f).get("telemetryPacketSets", [])
    packet_ids = set()
    for packet_set in packet_sets:
        for packet in packet_set.get("members", []):
            if any(fnmatch.fnmatchcase(member, pattern)
                   for member in packet.get("members", [])
                   for pattern in channel_patterns):
                packet_ids.add(packet["id"])
    return sorted(packet_ids)


def anchor_relative_mdb_paths(instance_config: dict, base_directory: Path) -> bool:
    """ Anchor relative MDB file paths in an instance configuration to a base directory

    Args:
        instance_config: a parsed yamcs.<instance>.yaml configuration
        base_directory: the directory relative MDB paths are resolved against
    Returns:
        True when at least one path was rewritten
    """
    changed = False
    for mdb in instance_config.get("mdb", []):
        file_path = mdb.get("args", {}).get("file", None)
        if file_path is not None and not Path(file_path).is_absolute():
            mdb["args"]["file"] = str((base_directory / file_path).resolve())
            changed = True
    return changed


CFDP_SERVICE_CLASS = "org.yamcs.cfdp.CfdpService"


def configure_cfdp(instance_config: dict, base_directory: Path,
                   local_entity_id: Optional[int] = None, remote_entity_id: Optional[int] = None,
                   entity_id_length: Optional[int] = None, sequence_length: Optional[int] = None,
                   bucket: Optional[str] = None) -> None:
    """ Apply the CFDP launcher settings to an instance configuration

    Anchors relative streamConfig sqlFile paths to the base directory (YAMCS resolves them against
    its working directory), then overrides the CFDP service arguments. Settings left as None keep the configuration's value.

    Args:
        instance_config: a parsed yamcs.<instance>.yaml configuration
        base_directory: the directory relative sqlFile paths are resolved against
        local_entity_id: CFDP entity id of YAMCS
        remote_entity_id: CFDP entity id of the F Prime deployment
        entity_id_length: size in bytes of CFDP entity ids
        sequence_length: size in bytes of CFDP transaction sequence numbers
        bucket: bucket receiving CFDP downlinked files
    """
    stream_config = instance_config.get("streamConfig") or {}
    for key in [key for key in stream_config if key.lower() == "sqlfile"]:
        was_list = isinstance(stream_config[key], list)
        sql_files = stream_config[key] if was_list else [stream_config[key]]
        sql_files = [sql_file if Path(sql_file).is_absolute() else str((base_directory / sql_file).resolve())
                     for sql_file in sql_files]
        stream_config[key] = sql_files if was_list else sql_files[0]

    services = instance_config.get("services") or []
    for service in services:
        if service.get("class", "") != CFDP_SERVICE_CLASS:
            continue
        args = service.setdefault("args", {})
        for name, value in (("entityIdLength", entity_id_length), ("sequenceNrLength", sequence_length),
                            ("incomingBucket", bucket)):
            if value is not None:
                args[name] = value
        for name, value in (("localEntities", local_entity_id), ("remoteEntities", remote_entity_id)):
            if value is not None:
                entities = args.setdefault(name, [{"name": "ground" if name == "localEntities" else "fprime"}])
                entities[0]["id"] = value


def construct_temporary_configuration(config_directory: Path, instances: List[str], dictionary: Path, uplink_port: int, downlink_port: int, tm_inject_port: int, realtime_only_channels: List[str], sdls_key_file: Optional[Path] = None, sdls_spi: int = 1, cfdp: Optional[dict] = None) -> Tuple[Path, str]:
    """ Construct a temporary YAMCS configuration directory

    The YAMCS configuration that ships with fprime-yamcs needs to be modified in several specific ways before running
    with YAMCS. These include:
        1. Updating the XTCE MDB file with the converted F Prime dictionary
        2. Updating the TM/TC processors to use the correct UDP ports
        3. Updating the TM/TC processors to use the correct dictionary constants
        4. Marking realtime-only telemetry channels as "do not archive" and switching the parameter
           archive to backfilling so those channels never reach the archives
        5. Optionally enabling SDLS AES-256-GCM decryption (TM) and encryption (TC) on the frame links
        6. Anchoring the stream SQL file and applying the CFDP settings (see configure_cfdp)
    Args:
        config_directory: The YAMCS configuration directory to use as a base for the temporary configuration
        instances: A list of YAMCS instance names to consider for configuration
        dictionary: The path to the F Prime dictionary file to convert and use for the XTCE MDB
        uplink_port: The UDP port to use for uplink (TC) communication with YAMCS
        downlink_port: The UDP port to use for downlink (TM) communication with YAMCS
        tm_inject_port: The UDP port to use for re-injecting split telemetry channel packets
        realtime_only_channels: Telemetry channel name patterns to keep realtime-only (not archived)
        sdls_key_file: 32-byte AES-256 key file enabling SDLS on the TM/TC frame links, or None to leave frames clear-text
        sdls_spi: SDLS security parameter index to use when sdls_key_file is set
        cfdp: keyword arguments for configure_cfdp, or None for the configuration's CFDP settings
    Returns:
        The path to the temporary YAMCS configuration directory and the fprime identified instance
    """

    # Create a temporary configuration directory that will be destroyed on exit
    yamcs_working_config_dir = Path(tempfile.mkdtemp())
    atexit.register(lambda: shutil.rmtree(yamcs_working_config_dir))

    # Copy the default configuration to the temporary directory
    shutil.copytree(config_directory, yamcs_working_config_dir, dirs_exist_ok=True)
    xtce_dictionary, fprime_instance = xtce_mdb_location(yamcs_working_config_dir, instances)

    print(f"[INFO] Updating YAMCS XTCE dictionary from {dictionary} to {xtce_dictionary}")
    subprocess.run(["fprime-to-xtce", "-o", str(xtce_dictionary), str(dictionary)], check=True)

    # YAMCS is launched without a controlled working directory, so relative MDB paths in
    # every instance configuration must be anchored to the temporary configuration directory
    for other_instance_path in sorted((yamcs_working_config_dir / "etc").glob("yamcs.*.yaml")):
        with other_instance_path.open() as f:
            other_instance_config = yaml.safe_load(f)
        if anchor_relative_mdb_paths(other_instance_config, yamcs_working_config_dir):
            with other_instance_path.open("w") as f:
                yaml.safe_dump(other_instance_config, f)

    print("[INFO] Setting ports for YAMCS UDP processors")
    instance_path = yamcs_working_config_dir / "etc" / f"yamcs.{fprime_instance}.yaml"
    assert instance_path.is_file(), f"YAMCS instance configuration {instance_path} not found."
    with instance_path.open() as f:
        instance_config = yaml.safe_load(f)
    frame_size = get_dictionary_constant(dictionary, "ComCfg.TmFrameFixedSize")
    spacecraft_id = get_dictionary_constant(dictionary, "ComCfg.SpacecraftId")
    realtime_only_ids = get_channel_ids(dictionary, realtime_only_channels)
    realtime_only_packet_ids = get_packet_ids(dictionary, realtime_only_channels) if realtime_only_channels else []
    for link in instance_config.get("dataLinks", []):
        print(link)
        if link.get("class", "") == "org.yamcs.tctm.ccsds.UdpTmFrameLink":
            print(f"[INFO] Setting downlink port for TM link {link.get('name', '')} to {downlink_port}")
            link["port"] = downlink_port
            link["frameLength"] = frame_size
            link["spacecraftId"] = spacecraft_id
            for vc in link.get("virtualChannels", []):
                # Space packets may span multiple TM frames (e.g. large telemetry
                # channels), so the maximum packet length is independent of (and can
                # exceed) the frame size. Allow the CCSDS maximum: 65536 + 6 header bytes.
                vc["maxPacketLength"] = 65542
                if realtime_only_ids:
                    vc.setdefault("packetPreprocessorArgs", {})["doNotArchiveChannelIds"] = realtime_only_ids
                if realtime_only_packet_ids:
                    vc.setdefault("packetPreprocessorArgs", {})["doNotArchivePacketIds"] = realtime_only_packet_ids
                if sdls_key_file is not None:
                    vc["encryptionSpis"] = [sdls_spi]
            if sdls_key_file is not None:
                print(f"[INFO] Enabling SDLS AES-256-GCM decryption (SPI {sdls_spi}) for TM link {link.get('name', '')}")
                link["encryption"] = [sdls_encryption_config(sdls_key_file, sdls_spi)]
        elif link.get("class", "") == "org.yamcs.tctm.UdpTmDataLink":
            print(f"[INFO] Setting split telemetry injection port for TM link {link.get('name', '')} to {tm_inject_port}")
            link["port"] = tm_inject_port
            if realtime_only_ids:
                link.setdefault("packetPreprocessorArgs", {})["doNotArchiveChannelIds"] = realtime_only_ids
            if realtime_only_packet_ids:
                link.setdefault("packetPreprocessorArgs", {})["doNotArchivePacketIds"] = realtime_only_packet_ids
        elif link.get("class", "") == "org.yamcs.tctm.ccsds.UdpTcFrameLink":
            print(f"[INFO] Setting uplink port for TC link {link.get('name', '')} to {uplink_port}")
            link["port"] = uplink_port
            link["maxFrameLength"] = frame_size
            link["spacecraftId"] = spacecraft_id
            if sdls_key_file is not None:
                print(f"[INFO] Enabling SDLS AES-256-GCM encryption (SPI {sdls_spi}) for TC link {link.get('name', '')}")
                link["encryption"] = [sdls_encryption_config(sdls_key_file, sdls_spi)]
                for vc in link.get("virtualChannels", []):
                    vc["encryptionSpi"] = sdls_spi
    if realtime_only_ids:
        print(f"[INFO] Keeping {len(realtime_only_ids)} telemetry channels "
              f"and {len(realtime_only_packet_ids)} telemetry packets realtime-only (not archived)")
        # The realtime filler archives parameters straight off the realtime processor, which would
        # bypass the "do not archive" packet flag. Switch to backfilling from the recorded tm table
        # (where the flagged packets are absent) so the excluded channels never reach the archive.
        for service in instance_config.get("services", []):
            if service.get("class", "") == "org.yamcs.parameterarchive.ParameterArchive":
                args = service.setdefault("args", {})
                args.setdefault("realtimeFiller", {})["enabled"] = False
                args.setdefault("backFiller", {})["automaticBackfilling"] = True
    configure_cfdp(instance_config, yamcs_working_config_dir, **(cfdp or {}))
    with instance_path.open("w") as f:
        yaml.safe_dump(instance_config, f)

    return  yamcs_working_config_dir, fprime_instance


def yamcs_web_url(config_directory: Path) -> str:
    """ Determine the YAMCS web interface URL from the YAMCS configuration

    Reads the HttpServer service port from "etc/yamcs.yaml" under the supplied configuration directory,
    falling back to the YAMCS default port (8090).

    Args:
        config_directory: The YAMCS configuration directory
    Returns:
        The URL of the YAMCS web interface
    """
    port = 8090
    yamcs_yaml = config_directory / "etc" / "yamcs.yaml"
    try:
        with yamcs_yaml.open() as f:
            for service in yaml.safe_load(f).get("services", []):
                if service.get("class", "").endswith(".HttpServer"):
                    port = service.get("args", {}).get("port", port)
                    break
    except Exception as exc:
        print(f"[WARNING] Failed to read HTTP port from {yamcs_yaml}: {exc}", file=sys.stderr)
    return f"http://127.0.0.1:{port}/"


def launch_browser(parsed_args):
    """ Open the YAMCS web interface in the default browser once it responds

    Polls the YAMCS web interface in a background thread and opens the default web browser once YAMCS is serving,
    mirroring the fprime-gds HTML GUI auto-open behavior.

    Args:
        parsed_args: parsed argument namespace
    """
    ui_url = yamcs_web_url(parsed_args.yamcs_config_dir)

    def poll_and_open():
        """Wait for the web interface to serve, then open the browser"""
        for _ in range(120):
            try:
                urllib.request.urlopen(ui_url, timeout=1)
                break
            except Exception:
                time.sleep(1)
        print(f"[INFO] Launched UI at: {ui_url}")
        if parsed_args.browser_auto_open:
            webbrowser.open(ui_url, new=0, autoraise=True)

    threading.Thread(target=poll_and_open, daemon=True).start()


def deployment_app_launchers(parsed_args):
    """ Launchers of the deployment binary: none when --no-app is given or no app is named

    --no-app wins over an app named on the command line or in fprime-gds.yml, as it does in fprime-gds.

    Args:
        parsed_args: parsed argument namespace
    Return:
        list holding launch_deployment_app, or an empty list
    """
    if getattr(parsed_args, "noapp", False) or not parsed_args.app:
        return []
    return [launch_deployment_app]


def launch_deployment_app(parsed_args):
    """ Launch the deployment binary connecting to the selected communication adapter

    Mirrors fprime-gds: the -p/-a arguments come from the adapter hosting the deployment (tcp-fast-server, ip).

    Args:
        parsed_args: parsed argument namespace
    Return:
        launched process
    """
    return launch_app(parsed_args, app_connection(parsed_args))


def launch_yamcs(parsed_args):
    """ Launch YAMCS """
    # Set up the environment variables required by YAMCS and fprime-yamcs
    environment = os.environ.copy()
    environment["FPRIME_DICTIONARY"] = parsed_args.dictionary
    environment["FPRIME_YAMCS_INSTANCE"] = parsed_args.yamcs_events_instance
    environment["FPRIME_YAMCS_TM_INJECT_PORT"] = str(parsed_args.udp_tm_inject_port)

    print(f"[INFO] Using FPRIME_DICTIONARY: {environment['FPRIME_DICTIONARY']}")
    print(f"[INFO] Using FPRIME_YAMCS_INSTANCE: {environment['FPRIME_YAMCS_INSTANCE']}")
    print(f"[INFO] Using YAMCS_DATA_DIR: {parsed_args.yamcs_data_dir.absolute()}")
    print(f"[INFO] Using YAMCS_CONFIG_DIR: {parsed_args.yamcs_config_dir.absolute()}")

    # High-rate telemetry (many packets/s) needs more heap than the JVM
    # default of 1/4 of physical RAM allows on small machines.
    jvm_args = ["-Xmx4g"]
    if parsed_args.yamcs_web_extension_dirs:
        extension_dirs = ",".join(str(d.absolute()) for d in parsed_args.yamcs_web_extension_dirs)
        jvm_args.append(f"-Dfprime.yamcs.webExtensions={extension_dirs}")

    plugin_jars = expand_jar_arguments(parsed_args.yamcs_plugin_jars)
    try:
        classpath = build_classpath(plugin_jars)
        java = find_java()
    except JavaResolutionException as exc:
        return launch_yamcs_maven(parsed_args, environment, jvm_args, plugin_jars, exc)

    parsed_args.yamcs_data_dir.mkdir(parents=True, exist_ok=True)
    return launch_process(
        yamcs_launch_command(java, classpath,
                             parsed_args.yamcs_config_dir.absolute() / "etc",
                             parsed_args.yamcs_data_dir.absolute(), jvm_args),
        name="YAMCS", env=environment)


def launch_yamcs_maven(parsed_args, environment, jvm_args, plugin_jars, reason: Exception):
    """ Launch YAMCS through Maven (fallback for source checkouts without prebuilt jars) """
    if plugin_jars:
        raise Exception(f"[ERROR] {reason} --yamcs-plugin-jars is not supported with the Maven fallback.")
    if shutil.which("mvn") is None:
        raise Exception(f"[ERROR] {reason} Alternatively install Maven (mvn) to build and run from source.")
    print(f"[WARNING] {reason} Falling back to Maven.", file=sys.stderr)
    discovered = discovered_plugin_jars()
    if discovered:
        print(f"[WARNING] {len(discovered)} entry-point plugin jar(s) will not be loaded under "
              "the Maven fallback.", file=sys.stderr)
    return launch_process(
        ["mvn", "-f", str(Path(__file__).resolve().parent / "yamcs" / "pom.xml"), "yamcs:run",
         f"-Dyamcs.configurationDirectory={parsed_args.yamcs_config_dir.absolute()}",
         f"-Dyamcs.directory={parsed_args.yamcs_data_dir.absolute()}",
         f"-Dyamcs.jvmArgs={' '.join(jvm_args)}"
        ],
                          env=environment)


def supports_data_transport() -> bool:
    """ True when the installed fprime-gds has the data_transport plugin category (nasa/fprime-gds#386) """
    return DATA_TRANSPORT_CATEGORY in Plugins.get_all_categories()


def gds_plugin_classes(category: str) -> list:
    """ Bound classes of the enabled start-up plugins of a category that the launcher starts

    fprime-gds's built-in custom-data-handlers-app only hosts data_handler plugins, so it is left out when none is
    installed. Without the data_transport category the standard GDS pipeline cannot be backed by YAMCS, so plugins
    built on it (GdsStandardApp) are left out with a warning.

    Args:
        category: "gds_app" or "gds_function"
    Returns:
        list of plugin classes bound to their arguments
    """
    selected = []
    for bound_class in Plugins.system().get_feature_classes(category):
        plugin_class = getattr(bound_class, "func", bound_class)
        if plugin_class is CustomDataHandlers and not Plugins(["data_handler"]).get_plugins("data_handler"):
            continue
        if issubclass(plugin_class, GdsStandardApp) and not supports_data_transport():
            print(f"[WARNING] Not launching {category} plugin '{plugin_name(plugin_class)}': it uses the standard GDS "
                  f"pipeline, which needs an fprime-gds with the {DATA_TRANSPORT_CATEGORY} plugin category to read "
                  "from YAMCS.", file=sys.stderr)
            continue
        selected.append(bound_class)
    return selected


def plugin_name(plugin_class) -> str:
    """ Name of a plugin class: get_name() when implemented, else the class name """
    return getattr(plugin_class, "get_name", lambda: plugin_class.__name__)()


def plugin_namespace(parsed_args):
    """ Build the namespace handed to the start-up plugins, with YAMCS as the backing data transport

    The namespace is the launcher's own (communication adapter selection and options, dictionary, logs, ...) plus
    the data transport: unless another transport was selected explicitly, `yamcs` is selected and pointed at the
    YAMCS server and instance of this launch. `--yamcs-url`, `--yamcs-instance` and `--yamcs-processor` given by the
    user are kept. The transport is then bound as fprime-gds does (connection_transport, connection_uri), so a
    plugin built on the standard GDS pipeline reads from and commands through YAMCS unchanged.

    Args:
        parsed_args: parsed argument namespace
    Returns:
        copy of the namespace for the plugins
    """
    namespace = copy.copy(parsed_args)
    if not supports_data_transport():
        return namespace
    from fprime_gds.executables.cli import MiddleWareParser
    from fprime_yamcs.gds.transport import YamcsClient

    if getattr(namespace, "zmq", True) and getattr(namespace, f"{DATA_TRANSPORT_CATEGORY}_selection", None) is None:
        namespace.data_transport_selection = YAMCS_DATA_TRANSPORT
        if getattr(namespace, "yamcs_url", None) in (None, YamcsClient.DEFAULT_URL):
            namespace.yamcs_url = yamcs_web_url(parsed_args.yamcs_config_dir).rstrip("/")
        if getattr(namespace, "yamcs_instance", None) is None and parsed_args.yamcs_events_instance is not None:
            namespace.yamcs_instance = str(parsed_args.yamcs_events_instance)
    return MiddleWareParser().handle_arguments(namespace, client=True)


def wait_for_yamcs(namespace, yamcs_process):
    """ Block until the YAMCS instance the plugins connect to is running

    The yamcs data transport fails to connect before the instance runs, so the plugins using it are started after
    it. A server that demands authentication is taken as running; after YAMCS_READY_TIMEOUT_SECONDS the plugins are
    launched regardless.

    Args:
        namespace: plugin namespace carrying yamcs_url and yamcs_instance
        yamcs_process: the launched YAMCS process, whose exit ends the wait with an error
    """
    from fprime_yamcs.gds.transport import redact_url, split_credentials

    url, _ = split_credentials(namespace.yamcs_url if "://" in namespace.yamcs_url else f"http://{namespace.yamcs_url}")
    instances_url = f"{url.rstrip('/')}/api/instances"
    wanted = getattr(namespace, "yamcs_instance", None)
    print(f"[INFO] Waiting for YAMCS at {redact_url(url)} before launching GDS plugins")
    deadline = time.monotonic() + YAMCS_READY_TIMEOUT_SECONDS
    while time.monotonic() < deadline:
        if yamcs_process.poll() is not None:
            raise Exception("[ERROR] YAMCS exited before the GDS plugins could be launched.")
        try:
            with urllib.request.urlopen(instances_url, timeout=1) as response:
                instances = json.load(response).get("instances", [])
            states = {instance.get("name"): instance.get("state") for instance in instances}
            if (states.get(wanted) if wanted is not None else next(iter(states.values()), None)) == "RUNNING":
                return
        except urllib.error.HTTPError as exc:
            if exc.code in (401, 403):
                return
        except Exception:
            pass
        time.sleep(YAMCS_READY_POLL_SECONDS)
    print(f"[WARNING] YAMCS not running after {YAMCS_READY_TIMEOUT_SECONDS} seconds; launching GDS plugins anyway.",
          file=sys.stderr)


def launch_gds_plugins(parsed_args, yamcs_process):
    """ Launch the gds_app and gds_function start-up plugins, backed by YAMCS

    Mirrors fprime-gds: each enabled gds_app plugin runs as its own process, each gds_function plugin is run in
    this process. Plugins built on the standard GDS pipeline (GdsStandardApp) and gds_function plugins are started
    once YAMCS runs; other gds_app plugins (e.g. one sitting in the communication path) are started right away.
    Nothing happens (and YAMCS is not waited for) when there is no plugin to launch.

    Args:
        parsed_args: parsed argument namespace
        yamcs_process: the launched YAMCS process
    """
    apps, functions = [gds_plugin_classes(category) for category in GDS_PLUGIN_CATEGORIES]
    if not apps and not functions:
        return
    namespace = plugin_namespace(parsed_args)
    pipeline_apps = [app for app in apps if issubclass(getattr(app, "func", app), GdsStandardApp)]
    for app in apps:
        if app not in pipeline_apps:
            launch_plugin(namespace, app(namespace=namespace))
    yamcs_backed = getattr(namespace, f"{DATA_TRANSPORT_CATEGORY}_selection", None) == YAMCS_DATA_TRANSPORT
    if yamcs_backed and (pipeline_apps or functions):
        wait_for_yamcs(namespace, yamcs_process)
    for app in pipeline_apps:
        launch_plugin(namespace, app(namespace=namespace))
    for function in functions:
        function().run(namespace)


def exit_on_termination_signals():
    """ Exit through the interpreter on SIGTERM and SIGHUP

    The launched processes are killed atexit, and atexit does not run when a signal's default action ends the
    interpreter. Exiting from the handler runs it, so a terminated launcher leaves no process behind.
    """
    def handler(signum, _frame):
        sys.exit(128 + signum)

    for name in ("SIGTERM", "SIGHUP"):
        if hasattr(signal, name):
            signal.signal(getattr(signal, name), handler)


def parse_args():
    """ Parse the arguments for F Prime YAMCS"""
    argument_handlers = [
        DictionaryParser,
        BinaryDeployment,
        LogDeployParser,
        YamcsPluginArgumentParser,
        YamcsParser
    ]
    # If the FPRIME_GDS_CONFIG_PATH environment variable is set, use it as the default configuration path
    if "FPRIME_GDS_CONFIG_PATH" in os.environ:
        ConfigDrivenParser.set_default_configuration(
            Path(os.environ["FPRIME_GDS_CONFIG_PATH"])
        )
    # Parse the arguments, and refine through all handlers
    Plugins.system(LAUNCHER_PLUGIN_CATEGORIES)
    args, _ = ConfigDrivenParser.parse_args(
        argument_handlers, "Run F prime deployment and GDS"
    )
    return args


def main():
    """ Main entrypoint for F Prime YAMCS

    This performs the argument processing, and then starts F Prime YAMCS.
    """
    parsed_args = parse_args()
    exit_on_termination_signals()
    try:
        launched_bridges = []
        check_communication_selection(parsed_args.communication_selection)
        if needs_comm_bridge(parsed_args.communication_selection):
            check_comm_bridge_ports(parsed_args)
            print(f"[INFO] Bridging '{parsed_args.communication_selection}' communication to YAMCS with fprime-comm-bridge")
            launched_bridges = [launch_comm_bridge]
        # First load the instances to find the XTCE MDB location, and convert the F Prime dictionary if needed
        instances = yamcs_instances(parsed_args.yamcs_config_dir)
        if not instances:
            raise Exception(f"No YAMCS instances found in {parsed_args.yamcs_config_dir / 'etc/yamcs.yaml'}")

        yamcs_config_dir, fprime_instance = construct_temporary_configuration(parsed_args.yamcs_config_dir, instances, parsed_args.dictionary, parsed_args.udp_uplink_port, parsed_args.udp_downlink_port, parsed_args.udp_tm_inject_port, parsed_args.yamcs_realtime_only_channels, parsed_args.yamcs_sdls_key_file, parsed_args.yamcs_sdls_spi,
            cfdp={
                "local_entity_id": parsed_args.yamcs_cfdp_local_entity_id,
                "remote_entity_id": parsed_args.yamcs_cfdp_remote_entity_id,
                "entity_id_length": parsed_args.yamcs_cfdp_entity_id_length,
                "sequence_length": parsed_args.yamcs_cfdp_sequence_length,
                "bucket": parsed_args.yamcs_cfdp_bucket,
            })
        parsed_args.yamcs_config_dir = yamcs_config_dir
        if parsed_args.yamcs_events_instance is None:
            parsed_args.yamcs_events_instance = fprime_instance
        launched_apps = deployment_app_launchers(parsed_args)
        processes = [launcher(parsed_args) for launcher in launched_bridges + launched_apps + [launch_yamcs]]
        if parsed_args.gui == "html":
            launch_browser(parsed_args)
        launch_gds_plugins(parsed_args, processes[-1])
        print("[INFO] F Prime/YAMCS is now running. CTRL-C to shutdown all components.")
        processes[-1].wait()
    except KeyboardInterrupt:
        print("[INFO] CTRL-C received. Exiting.")
    except Exception as exc:
        print(f"[INFO] Shutting down F Prime/YAMCS due to error. {str(exc)}", file=sys.stderr)
        return 1
    # Processes are killed atexit
    return 0


if __name__ == "__main__":
    main()
