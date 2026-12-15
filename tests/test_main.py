""" Tests for fprime_yamcs.__main__: launcher argument handling and configuration rewriting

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
import json
import signal
import subprocess
import sys
import time
from argparse import Namespace
from pathlib import Path
from unittest.mock import patch

import pytest
import yaml

from fprime_gds.executables.apps import CustomDataHandlers, GdsApp, GdsFunction, GdsStandardApp
from fprime_gds.executables.cli import ParserBase
from fprime_gds.plugin.system import Plugins

from fprime_yamcs import __main__ as main_module
from fprime_yamcs.__main__ import (
    LAUNCHER_PLUGIN_CATEGORIES,
    YamcsParser,
    YamcsPluginArgumentParser,
    anchor_relative_mdb_paths,
    check_comm_bridge_ports,
    check_communication_selection,
    comm_bridge_arguments,
    configure_cfdp,
    gds_plugin_classes,
    deployment_app_launchers,
    get_dictionary_constant,
    launch_comm_bridge,
    launch_deployment_app,
    launch_gds_plugins,
    launch_yamcs_maven,
    needs_comm_bridge,
    plugin_namespace,
    supports_data_transport,
    wait_for_yamcs,
    without_options,
)

DICTIONARY = Path("/deploy/dict/RefTopologyDictionary.json")


def make_args(tmp_path, **overrides):
    """Build a parsed-argument namespace with valid defaults"""
    values = {
        "yamcs_config_dir": tmp_path,
        "yamcs_web_extension_dirs": [],
        "yamcs_plugin_jars": [],
        "yamcs_sdls_key_file": None,
        "yamcs_sdls_spi": 1,
    }
    values.update(overrides)
    return Namespace(**values)


class TestHandleArguments:
    """YamcsParser.handle_arguments validation of plugin jars and web extension dirs"""

    def handle(self, args, discovered=()):
        with patch.object(main_module, "discovered_web_extension_dirs",
                          return_value=list(discovered)):
            return YamcsParser().handle_arguments(args)

    def test_missing_plugin_jar_rejected(self, tmp_path):
        args = make_args(tmp_path, yamcs_plugin_jars=[tmp_path / "missing.jar"])
        with pytest.raises(Exception, match="does not exist"):
            self.handle(args)

    def test_empty_plugin_jar_directory_warns(self, tmp_path, capsys):
        empty = tmp_path / "empty"
        empty.mkdir()
        args = self.handle(make_args(tmp_path, yamcs_plugin_jars=[empty]))
        assert args.yamcs_plugin_jars == [empty]
        assert "contains no *.jar files" in capsys.readouterr().err

    def test_explicit_extension_dir_must_exist(self, tmp_path):
        args = make_args(tmp_path, yamcs_web_extension_dirs=[tmp_path / "missing"])
        with pytest.raises(Exception, match="is not a directory"):
            self.handle(args)

    def test_explicit_extension_dir_rejects_whitespace(self, tmp_path):
        spaced = tmp_path / "has space"
        spaced.mkdir()
        args = make_args(tmp_path, yamcs_web_extension_dirs=[spaced])
        with pytest.raises(Exception, match="commas or whitespace"):
            self.handle(args)

    def test_discovered_extension_dirs_appended(self, tmp_path):
        discovered = tmp_path / "discovered"
        discovered.mkdir()
        args = self.handle(make_args(tmp_path), discovered=[discovered])
        assert args.yamcs_web_extension_dirs == [discovered]

    def test_bad_discovered_extension_dir_skipped(self, tmp_path, capsys):
        good = tmp_path / "good"
        good.mkdir()
        bad = tmp_path / "has space"
        bad.mkdir()
        args = self.handle(make_args(tmp_path), discovered=[bad, good])
        assert args.yamcs_web_extension_dirs == [good]
        assert "Skipping discovered web extension" in capsys.readouterr().err


class TestGetDictionaryConstant:
    """get_dictionary_constant looks constants up by name"""

    def write_dictionary(self, tmp_path, constants):
        dictionary = tmp_path / "dictionary.json"
        dictionary.write_text(json.dumps({"constants": constants}))
        return dictionary

    def test_lookup_by_name(self, tmp_path):
        dictionary = self.write_dictionary(tmp_path, [
            {"qualifiedName": "ComCfg.SpacecraftId", "value": 68},
            {"qualifiedName": "Other", "value": 1},
            {"qualifiedName": "ComCfg.TmFrameFixedSize", "value": 1024},
        ])
        assert get_dictionary_constant(dictionary, "ComCfg.TmFrameFixedSize") == 1024
        assert get_dictionary_constant(dictionary, "ComCfg.SpacecraftId") == 68

    def test_missing_constant_rejected(self, tmp_path):
        dictionary = self.write_dictionary(tmp_path, [{"qualifiedName": "ComCfg.SpacecraftId", "value": 68}])
        with pytest.raises(ValueError, match="ComCfg.TmFrameFixedSize"):
            get_dictionary_constant(dictionary, "ComCfg.TmFrameFixedSize")


class TestAnchorRelativeMdbPaths:
    """anchor_relative_mdb_paths rewrites relative MDB file paths only"""

    def test_relative_path_anchored(self, tmp_path):
        config = {"mdb": [{"args": {"file": "mdb/fprime.xtce.xml"}}]}
        assert anchor_relative_mdb_paths(config, tmp_path) is True
        assert config["mdb"][0]["args"]["file"] == str((tmp_path / "mdb/fprime.xtce.xml").resolve())

    def test_absolute_path_untouched(self, tmp_path):
        absolute = str((tmp_path / "fprime.xtce.xml").resolve())
        config = {"mdb": [{"args": {"file": absolute}}]}
        assert anchor_relative_mdb_paths(config, tmp_path) is False
        assert config["mdb"][0]["args"]["file"] == absolute

    def test_no_mdb_section(self, tmp_path):
        assert anchor_relative_mdb_paths({}, tmp_path) is False


SHIPPED_CONFIG = Path(main_module.__file__).parent / "yamcs" / "src" / "main" / "yamcs"
CFDP_CLASS = "org.yamcs.cfdp.CfdpService"


def shipped_instance_config():
    """The instance configuration shipped with fprime-yamcs"""
    return yaml.safe_load((SHIPPED_CONFIG / "etc" / "yamcs.fprime-project.yaml").read_text())


def cfdp_args(config):
    """Arguments of the CFDP service of a configuration"""
    return [service for service in config["services"] if service.get("class") == CFDP_CLASS][0]["args"]


class TestConfigureCfdp:
    """configure_cfdp anchors the stream SQL file and applies the --yamcs-cfdp-* settings"""

    def test_shipped_defaults_match_fprime(self, tmp_path):
        config = shipped_instance_config()
        configure_cfdp(config, tmp_path)
        args = cfdp_args(config)
        assert args["inStream"] == "cfdp_in" and args["outStream"] == "cfdp_out"
        assert args["entityIdLength"] == 4 and args["sequenceNrLength"] == 4
        assert args["incomingBucket"] == "cfdpDown"
        assert args["localEntities"] == [{"name": "ground", "id": 100}]
        assert args["remoteEntities"] == [{"name": "fprime", "id": 42}]

    def test_shipped_sql_file_anchored_and_present(self, tmp_path):
        config = shipped_instance_config()
        configure_cfdp(config, SHIPPED_CONFIG)
        sql_file = Path(config["streamConfig"]["sqlFile"])
        assert sql_file.is_absolute() and sql_file.is_file()
        sql = sql_file.read_text()
        assert "create stream cfdp_in" in sql and "create stream cfdp_out" in sql
        assert "insert into tc_realtime" in sql

    def test_tc_stream_created_before_sql_file(self, tmp_path):
        """The launcher dumps sorted keys; the SQL file inserts into tc_realtime"""
        config = shipped_instance_config()
        configure_cfdp(config, tmp_path)
        keys = list(yaml.safe_load(yaml.safe_dump(config))["streamConfig"])
        tc_key = [key for key in keys if key.lower() == "tc"][0]
        assert keys.index(tc_key) < keys.index("sqlFile")

    def test_file_packet_service_unchanged(self, tmp_path):
        config = shipped_instance_config()
        configure_cfdp(config, tmp_path)
        file_services = [service for service in config["services"]
                         if service.get("class", "").endswith("FprimeFilePacketService")]
        assert len(file_services) == 1 and file_services[0]["args"]["fileApid"] == 3

    def test_overrides(self, tmp_path):
        config = shipped_instance_config()
        configure_cfdp(config, tmp_path, local_entity_id=7, remote_entity_id=9, entity_id_length=2,
                       sequence_length=8, bucket="products")
        args = cfdp_args(config)
        assert args["localEntities"][0] == {"name": "ground", "id": 7}
        assert args["remoteEntities"][0] == {"name": "fprime", "id": 9}
        assert args["entityIdLength"] == 2 and args["sequenceNrLength"] == 8
        assert args["incomingBucket"] == "products"

    def test_configuration_without_cfdp_untouched(self, tmp_path):
        config = {"services": [{"class": "org.yamcs.archive.ReplayServer"}], "streamConfig": {"tm": ["tm_realtime"]}}
        expected = yaml.safe_load(yaml.safe_dump(config))
        configure_cfdp(config, tmp_path, local_entity_id=7)
        assert config == expected
        configure_cfdp({}, tmp_path)


def parse_comm_args(*argv):
    """Parse launcher plugin and YAMCS arguments the way the launcher does, with a nominal dictionary path"""
    Plugins.system(LAUNCHER_PLUGIN_CATEGORIES)
    with patch.object(main_module, "discovered_web_extension_dirs", return_value=[]):
        with patch.object(sys, "argv", ["fprime-yamcs", *argv]):
            args, _ = ParserBase.parse_args([YamcsPluginArgumentParser, YamcsParser], "test")
    args.dictionary = DICTIONARY
    return args


def contains_sequence(arguments, expected):
    """True when the expected argument sequence appears contiguously in the arguments"""
    return any(arguments[i:i + len(expected)] == expected for i in range(len(arguments)))


class TestCommBridgeAutostart:
    """The launcher bridges every communication adapter other than udp through fprime-comm-bridge"""

    def test_default_selection_is_tcp_fast_server_on_gds_port(self):
        args = parse_comm_args()
        assert args.communication_selection == "tcp-fast-server"
        assert args.tcp_fast_port == 50000
        assert needs_comm_bridge(args.communication_selection) is True

    def test_udp_selection_needs_no_bridge(self):
        args = parse_comm_args("--communication-selection", "udp")
        assert needs_comm_bridge(args.communication_selection) is False

    @pytest.mark.parametrize("selection", ["tcp-fast-server", "tcp-fast-client", "ip", "uart"])
    def test_non_udp_selection_needs_bridge(self, selection):
        assert needs_comm_bridge(selection) is True

    def test_none_selection_needs_no_bridge(self):
        assert needs_comm_bridge("none") is False

    def test_launcher_exposes_only_communication_plugins(self):
        args = parse_comm_args()
        assert not hasattr(args, "framing_selection")

    def test_default_bridge_arguments(self):
        arguments = comm_bridge_arguments(parse_comm_args())
        assert arguments[:2] == ["--communication-selection", "tcp-fast-server"]
        for expected in (["--tcp-fast-port", "50000"],
                         ["--framing-selection", "tm-frame-aggregator"],
                         ["--dictionary", str(DICTIONARY)],
                         ["--udp-fast-address", "127.0.0.1", "--udp-fast-send-port", "50000"],
                         ["--udp-fast-bind-address", "127.0.0.1", "--udp-fast-recv-port", "50001"]):
            assert contains_sequence(arguments, expected), expected
        assert arguments[-8:] == ["--udp-fast-address", "127.0.0.1", "--udp-fast-send-port", "50000",
                                  "--udp-fast-bind-address", "127.0.0.1", "--udp-fast-recv-port", "50001"]

    def test_bridge_arguments_carry_tcp_fast_options(self):
        args = parse_comm_args("--communication-selection", "tcp-fast-client", "--tcp-fast-address", "10.0.0.7",
                               "--tcp-fast-port", "50123", "--udp-downlink-port", "60000")
        arguments = comm_bridge_arguments(args)
        for expected in (["--communication-selection", "tcp-fast-client"], ["--tcp-fast-address", "10.0.0.7"],
                         ["--tcp-fast-port", "50123"], ["--udp-fast-send-port", "60000"],
                         ["--udp-fast-recv-port", "50001"]):
            assert contains_sequence(arguments, expected), expected

    def test_bridge_arguments_reproduce_adapter_and_yamcs_ports(self):
        args = parse_comm_args("--communication-selection", "ip", "--ip-port", "50050", "--ip-client",
                               "--udp-downlink-port", "60000", "--udp-uplink-port", "60001")
        arguments = comm_bridge_arguments(args)
        for expected in (["--communication-selection", "ip"], ["--ip-port", "50050"], ["--ip-client"],
                         ["--framing-selection", "tm-frame-aggregator"],
                         ["--udp-fast-address", "127.0.0.1", "--udp-fast-send-port", "60000"],
                         ["--udp-fast-bind-address", "127.0.0.1", "--udp-fast-recv-port", "60001"]):
            assert contains_sequence(arguments, expected), expected

    def test_bridge_arguments_carry_uart_options(self):
        args = parse_comm_args("--communication-selection", "uart", "--uart-device", "/dev/ttyUSB3",
                               "--uart-baud", "115200")
        arguments = comm_bridge_arguments(args)
        assert arguments[:2] == ["--communication-selection", "uart"]
        assert arguments[arguments.index("--uart-device") + 1] == "/dev/ttyUSB3"
        assert arguments[arguments.index("--uart-baud") + 1] == "115200"

    def test_bridge_ground_options_forwarded_once(self):
        """The launcher's reproduced udp-fast defaults must not precede the bridge's explicit ground options"""
        arguments = comm_bridge_arguments(parse_comm_args("--udp-downlink-port", "60000"))
        for option in ("--udp-fast-address", "--udp-fast-send-port", "--udp-fast-bind-address",
                       "--udp-fast-recv-port"):
            assert arguments.count(option) == 1, option
        assert "--udp-fast-allowed-source" not in arguments
        assert arguments[arguments.index("--udp-fast-send-port") + 1] == "60000"

    def test_without_options_drops_option_and_values(self):
        arguments = ["--communication-selection", "uart", "--udp-fast-allowed-source", "10.0.0.1", "10.0.0.2",
                     "--uart-baud", "9600", "--udp-fast-send-port", "50000", "--ip-client"]
        assert without_options(arguments, "--udp-fast-") == ["--communication-selection", "uart", "--uart-baud",
                                                              "9600", "--ip-client"]

    def test_udp_fast_selection_rejected(self):
        with pytest.raises(Exception, match="YAMCS-side adapter"):
            check_communication_selection("udp-fast")

    @pytest.mark.parametrize("selection", ["udp", "none", "tcp-fast-server", "uart"])
    def test_other_selections_accepted(self, selection):
        check_communication_selection(selection)

    def test_ip_port_colliding_with_yamcs_rejected(self):
        args = parse_comm_args("--communication-selection", "ip", "--ip-port", "50001")
        with pytest.raises(Exception, match="collides with YAMCS --udp-uplink-port"):
            check_comm_bridge_ports(args)

    def test_distinct_ip_port_accepted(self):
        check_comm_bridge_ports(parse_comm_args("--communication-selection", "ip", "--ip-port", "50050"))

    def test_tcp_fast_port_may_match_yamcs_udp_port(self):
        """TCP and UDP port spaces are disjoint, so the default TCP 50000 coexists with the UDP TM intake on 50000"""
        check_comm_bridge_ports(parse_comm_args())

    @pytest.mark.parametrize("argv, expected", [
        ([], ("127.0.0.1", 50000)),
        (["--tcp-fast-address", "192.168.1.5", "--tcp-fast-port", "50123"], ("192.168.1.5", 50123)),
        (["--communication-selection", "ip", "--ip-address", "192.168.1.5", "--ip-port", "50050"],
         ("192.168.1.5", 50050)),
    ])
    def test_deployment_app_connects_to_hosting_adapter(self, argv, expected):
        args = parse_comm_args(*argv)
        with patch.object(main_module, "launch_app") as launch:
            launch_deployment_app(args)
        assert launch.call_args.args == (args, expected)

    @pytest.mark.parametrize("noapp, app, launched", [
        (False, Path("bin/Deployment"), True),
        (True, "bin/Deployment", False),  # --no-app with an app named in fprime-gds.yml: left as text
        (True, None, False),
        (False, None, False),
        (False, "", False),
    ])
    def test_no_app_overrides_a_named_app(self, noapp, app, launched):
        args = Namespace(noapp=noapp, app=app)
        assert deployment_app_launchers(args) == ([launch_deployment_app] if launched else [])

    def test_sdls_key_file_does_not_alter_deployment_arguments(self, tmp_path):
        """The key file configures YAMCS only; the deployment's -k comes from --application-arguments"""
        key_file = tmp_path / "sdls.key"
        key_file.write_bytes(bytes(32))
        args = parse_comm_args("--communication-selection", "udp", "--yamcs-sdls-key-file", str(key_file))
        args.application_arguments = None
        with patch.object(main_module, "launch_app") as launch:
            launch_deployment_app(args)
        assert args.application_arguments is None
        assert launch.call_args.args == (args, None)

    def test_launch_runs_comm_module(self):
        args = parse_comm_args("--communication-selection", "ip", "--ip-port", "50050")
        with patch.object(main_module, "launch_process") as launch:
            launch_comm_bridge(args)
        command = launch.call_args.args[0]
        assert command[:4] == [sys.executable, "-u", "-m", "fprime_gds.executables.comm_bridge"]
        assert command[4:] == comm_bridge_arguments(args)
        assert launch.call_args.kwargs["name"] == "fprime-comm-bridge[ip]"


class TestMavenFallback:
    """launch_yamcs_maven rejects unsupported configurations before launching"""

    def test_plugin_jars_rejected(self, tmp_path):
        args = make_args(tmp_path)
        with pytest.raises(Exception, match="--yamcs-plugin-jars is not supported"):
            launch_yamcs_maven(args, {}, [], [tmp_path / "plugin.jar"], Exception("reason"))

    def test_missing_maven_rejected(self, tmp_path):
        args = make_args(tmp_path)
        with patch.object(main_module.shutil, "which", return_value=None):
            with pytest.raises(Exception, match="install Maven"):
                launch_yamcs_maven(args, {}, [], [], Exception("reason"))


class PlainApp(GdsApp):
    """gds_app plugin that does not use the standard GDS pipeline (e.g. one sitting in the communication path)"""

    def __init__(self, namespace=None):
        super().__init__()

    @classmethod
    def get_name(cls):
        return "plain-app"

    def get_process_invocation(self, namespace=None):
        return ["plain-app"]


class PipelineApp(GdsStandardApp):
    """gds_app plugin built on the standard GDS pipeline"""

    def __init__(self, **kwargs):
        super().__init__(**kwargs)

    @classmethod
    def get_name(cls):
        return "pipeline-app"

    def start(self, pipeline):
        pass


class Function(GdsFunction):
    """gds_function plugin recording the namespace it is run with"""
    ran_with = []

    def run(self, parsed_args):
        Function.ran_with.append(parsed_args)


def parse_plugin_args(tmp_path, *argv):
    """Parse launcher arguments and complete them the way main() does before the plugins are launched"""
    args = parse_comm_args(*argv)
    args.yamcs_config_dir = tmp_path
    args.yamcs_events_instance = "fprime-project"
    args.logs = str(tmp_path)
    return args


def feature_classes(apps=(), functions=()):
    """Stand-in for the plugin system's enabled start-up plugin classes"""
    return lambda category: list({"gds_app": apps, "gds_function": functions}[category])


requires_data_transport = pytest.mark.skipif(not supports_data_transport(),
                                             reason="fprime-gds without the data_transport plugin category")


class TestGdsPlugins:
    """The launcher starts the gds_app and gds_function start-up plugins with YAMCS as their data transport"""

    def test_launcher_loads_start_up_plugin_categories(self):
        assert LAUNCHER_PLUGIN_CATEGORIES == ["communication", "gds_app", "gds_function"]
        assert hasattr(parse_comm_args(), "disable_custom_data_handlers_app")

    def test_start_up_plugin_can_be_disabled(self):
        assert parse_comm_args("--disable-custom-data-handlers-app").disable_custom_data_handlers_app is True

    def test_built_in_data_handler_host_skipped_without_data_handlers(self):
        with patch.object(Plugins.system(), "get_feature_classes", feature_classes(apps=[CustomDataHandlers])), \
             patch.object(Plugins, "get_plugins", return_value=[]):
            assert gds_plugin_classes("gds_app") == []

    def test_built_in_data_handler_host_kept_with_data_handlers(self):
        with patch.object(Plugins.system(), "get_feature_classes", feature_classes(apps=[CustomDataHandlers])), \
             patch.object(Plugins, "get_plugins", return_value=[object()]), \
             patch.object(main_module, "supports_data_transport", return_value=True):
            assert gds_plugin_classes("gds_app") == [CustomDataHandlers]

    def test_pipeline_plugin_skipped_without_data_transport_category(self, capsys):
        with patch.object(Plugins.system(), "get_feature_classes", feature_classes(apps=[PipelineApp, PlainApp])), \
             patch.object(main_module, "supports_data_transport", return_value=False):
            assert gds_plugin_classes("gds_app") == [PlainApp]
        assert "Not launching gds_app plugin 'pipeline-app'" in capsys.readouterr().err

    def test_nothing_launched_without_plugins(self, tmp_path):
        """No plugin to launch: no namespace is built, YAMCS is not waited for, nothing is started"""
        with patch.object(main_module, "gds_plugin_classes", return_value=[]), \
             patch.object(main_module, "plugin_namespace") as namespace, \
             patch.object(main_module, "wait_for_yamcs") as wait, \
             patch.object(main_module, "launch_plugin") as launch:
            launch_gds_plugins(parse_plugin_args(tmp_path), None)
        assert not namespace.called and not wait.called and not launch.called

    def test_plain_app_launched_without_waiting_for_yamcs(self, tmp_path):
        args = parse_plugin_args(tmp_path)
        with patch.object(main_module, "gds_plugin_classes", feature_classes(apps=[PlainApp])), \
             patch.object(main_module, "wait_for_yamcs") as wait, \
             patch.object(main_module, "launch_plugin") as launch:
            launch_gds_plugins(args, None)
        assert not wait.called
        namespace, instance = launch.call_args.args
        assert isinstance(instance, PlainApp)
        assert namespace is not args
        assert namespace.communication_selection == "tcp-fast-server" and namespace.tcp_fast_port == 50000
        assert namespace.dictionary == DICTIONARY and namespace.logs == str(tmp_path)

    @requires_data_transport
    def test_pipeline_app_and_function_launched_after_yamcs_runs(self, tmp_path):
        order = []
        Function.ran_with.clear()
        process = object()
        with patch.object(main_module, "gds_plugin_classes",
                          feature_classes(apps=[PipelineApp, PlainApp], functions=[Function])), \
             patch.object(main_module, "wait_for_yamcs", side_effect=lambda *_: order.append("wait")) as wait, \
             patch.object(main_module, "launch_plugin",
                          side_effect=lambda _, instance: order.append(instance.get_name())):
            launch_gds_plugins(parse_plugin_args(tmp_path), process)
        assert order == ["plain-app", "wait", "pipeline-app"]
        assert wait.call_args.args[1] is process
        assert [namespace.data_transport_selection for namespace in Function.ran_with] == ["yamcs"]

    @requires_data_transport
    def test_namespace_selects_yamcs_transport_of_this_launch(self, tmp_path):
        (tmp_path / "etc").mkdir()
        (tmp_path / "etc" / "yamcs.yaml").write_text(
            "services:\n  - class: org.yamcs.http.HttpServer\n    args:\n      port: 8123\n")
        args = parse_plugin_args(tmp_path)
        namespace = plugin_namespace(args)
        assert args.data_transport_selection is None
        assert namespace.data_transport_selection == "yamcs"
        assert namespace.yamcs_url == "http://127.0.0.1:8123"
        assert namespace.yamcs_instance == "fprime-project"
        assert namespace.yamcs_processor is None
        assert namespace.connection_uri == "yamcs://127.0.0.1:8123"
        assert namespace.connection_transport.func.get_name() == "yamcs"
        assert namespace.connection_transport.keywords["yamcs_instance"] == "fprime-project"

    @requires_data_transport
    def test_namespace_keeps_explicit_yamcs_options(self, tmp_path):
        namespace = plugin_namespace(parse_plugin_args(
            tmp_path, "--yamcs-url", "https://user:secret@yamcs.example:8443", "--yamcs-instance", "other",
            "--yamcs-processor", "replay"))
        assert namespace.data_transport_selection == "yamcs"
        assert namespace.yamcs_url == "https://user:secret@yamcs.example:8443"
        assert (namespace.yamcs_instance, namespace.yamcs_processor) == ("other", "replay")

    @requires_data_transport
    def test_namespace_keeps_explicit_transport_selection(self, tmp_path):
        namespace = plugin_namespace(parse_plugin_args(tmp_path, "--data-transport-selection", "zmq"))
        assert namespace.data_transport_selection == "zmq"
        assert namespace.yamcs_instance is None
        with patch.object(main_module, "gds_plugin_classes", feature_classes(apps=[PipelineApp])), \
             patch.object(main_module, "wait_for_yamcs") as wait, patch.object(main_module, "launch_plugin"):
            launch_gds_plugins(parse_plugin_args(tmp_path, "--data-transport-selection", "zmq"), None)
        assert not wait.called

    @requires_data_transport
    def test_pipeline_app_invocation_carries_yamcs_transport(self, tmp_path):
        namespace = plugin_namespace(parse_plugin_args(tmp_path))
        with patch.object(main_module, "gds_plugin_classes", feature_classes(apps=[PipelineApp])), \
             patch.object(main_module, "wait_for_yamcs"), \
             patch("fprime_gds.executables.run_deployment.launch_process") as launch:
            launch_gds_plugins(parse_plugin_args(tmp_path), None)
        command = launch.call_args.args[0]
        for expected in (["--data-transport-selection", "yamcs"], ["--yamcs-url", namespace.yamcs_url],
                         ["--yamcs-instance", "fprime-project"], ["--dictionary", str(DICTIONARY)]):
            assert contains_sequence(command, expected), expected
        assert (tmp_path / "pipeline-app").is_dir()

    def test_namespace_unchanged_without_data_transport_category(self, tmp_path):
        args = parse_plugin_args(tmp_path)
        with patch.object(main_module, "supports_data_transport", return_value=False):
            namespace = plugin_namespace(args)
        assert namespace is not args and vars(namespace) == vars(args)

    @pytest.mark.parametrize("argv, expected", [
        ([], "connect:127.0.0.1:50000"),
        (["--tcp-fast-address", "192.168.1.5", "--tcp-fast-port", "50123"], "connect:192.168.1.5:50123"),
        (["--communication-selection", "ip", "--ip-port", "50050"], "connect:127.0.0.1:50050"),
        (["--communication-selection", "udp"], None),
    ])
    def test_namespace_locates_bridge_tcp_server(self, tmp_path, argv, expected):
        """A plugin in the communication path (fprime-link-emulator) finds the bridge's TCP server as fprime-gds's"""
        gds_plugin = pytest.importorskip("fprime_link_emulator.gds_plugin")
        with patch.object(main_module, "supports_data_transport", return_value=False):
            assert gds_plugin.ground_endpoint(plugin_namespace(parse_plugin_args(tmp_path, *argv))) == expected


class FakeResponse:
    """urlopen() response of the YAMCS instances API"""

    def __init__(self, instances):
        self.instances = instances

    def __enter__(self):
        return self

    def __exit__(self, *_):
        return False

    def read(self, *_):
        return json.dumps({"instances": self.instances}).encode()


class FakeProcess:
    """Launched process with a fixed poll() result"""

    def __init__(self, returncode=None):
        self.returncode = returncode

    def poll(self):
        return self.returncode


class TestWaitForYamcs:
    """wait_for_yamcs blocks until the instance of the plugins runs"""
    NAMESPACE = Namespace(yamcs_url="http://user:secret@127.0.0.1:8090", yamcs_instance="fprime-project")

    def wait(self, responses, process=None):
        with patch.object(main_module.urllib.request, "urlopen", side_effect=responses) as urlopen, \
             patch.object(main_module.time, "sleep"):
            wait_for_yamcs(self.NAMESPACE, process or FakeProcess())
        return urlopen

    def test_returns_once_instance_runs(self, capsys):
        urlopen = self.wait([
            OSError("connection refused"),
            FakeResponse([{"name": "fprime-project", "state": "INITIALIZING"}]),
            FakeResponse([{"name": "other", "state": "RUNNING"}, {"name": "fprime-project", "state": "RUNNING"}]),
        ])
        assert urlopen.call_count == 3
        assert urlopen.call_args.args[0] == "http://127.0.0.1:8090/api/instances"
        assert "secret" not in capsys.readouterr().out

    def test_authenticating_server_is_running(self):
        error = main_module.urllib.error.HTTPError("http://127.0.0.1:8090", 401, "Unauthorized", None, None)
        assert self.wait([error]).call_count == 1

    def test_yamcs_exit_ends_wait(self):
        with pytest.raises(Exception, match="YAMCS exited"):
            self.wait([], FakeProcess(returncode=1))

    def test_timeout_warns_and_returns(self, capsys):
        with patch.object(main_module, "YAMCS_READY_TIMEOUT_SECONDS", 0):
            assert self.wait([]).call_count == 0
        assert "launching GDS plugins anyway" in capsys.readouterr().err


class TestCfdpArguments:
    """--yamcs-cfdp-* arguments default to the configuration's values"""

    def test_defaults(self):
        args = parse_comm_args()
        assert args.yamcs_cfdp_local_entity_id is None and args.yamcs_cfdp_remote_entity_id is None
        assert args.yamcs_cfdp_entity_id_length is None and args.yamcs_cfdp_sequence_length is None
        assert args.yamcs_cfdp_bucket is None

    def test_overrides(self):
        args = parse_comm_args("--yamcs-cfdp-local-entity-id", "7", "--yamcs-cfdp-remote-entity-id", "9",
                               "--yamcs-cfdp-entity-id-length", "2", "--yamcs-cfdp-sequence-length", "8",
                               "--yamcs-cfdp-bucket", "products")
        assert (args.yamcs_cfdp_local_entity_id, args.yamcs_cfdp_remote_entity_id) == (7, 9)
        assert (args.yamcs_cfdp_entity_id_length, args.yamcs_cfdp_sequence_length) == (2, 8)
        assert args.yamcs_cfdp_bucket == "products"


@pytest.mark.skipif(sys.platform == "win32", reason="POSIX signals")
@pytest.mark.parametrize("name", ["SIGTERM", "SIGHUP"])
def test_termination_signal_runs_atexit(tmp_path, name):
    """ A terminated launcher runs its atexit functions, which kill the launched processes """
    marker = tmp_path / "atexit-ran"
    ready = tmp_path / "ready"
    script = (
        "import atexit, pathlib, time\n"
        "from fprime_yamcs.__main__ import exit_on_termination_signals\n"
        f"atexit.register(lambda: pathlib.Path({str(marker)!r}).touch())\n"
        "exit_on_termination_signals()\n"
        f"pathlib.Path({str(ready)!r}).touch()\n"
        "time.sleep(30)\n"
    )
    process = subprocess.Popen([sys.executable, "-c", script])
    try:
        for _ in range(100):
            if ready.exists():
                break
            process.poll()
            assert process.returncode is None
            time.sleep(0.1)
        signum = getattr(signal, name)
        process.send_signal(signum)
        assert process.wait(timeout=10) == 128 + signum
    finally:
        process.kill()
    assert marker.exists()
