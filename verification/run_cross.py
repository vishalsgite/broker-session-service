"""Opt-in packaged BSS and MBDC test-component joins on Java 21.

Run after both projects' Maven verification. Only previously built artifacts are
used. One new data directory per attempt. The cache probe uses Testcontainers.
"""
import argparse
import hashlib
import os
from pathlib import Path
import subprocess
import tempfile
import xml.etree.ElementTree as xml

HERE = Path(__file__).resolve().parent
JAR = HERE.parent / "target" / "broker-session-service-1.0.0.jar"
MODES = {
    "roles": "dhan.PairBridge",
    "shift": "dhan.Shift",
    "capacity": "dhan.PairBridge",
    "tie": "dhan.TransportRace",
    "rates": "dhan.RateBridge",
    "cache": "connectivity.ownership.CacheBridge",
}


def classpath(mbdc, compiled):
    # Use a successful MBDC Maven run with a trusted local dependency cache.
    target = mbdc / "target"
    reports = list((target / "surefire-reports").glob("TEST-*.xml"))
    if not reports:
        raise ValueError("Missing MBDC Surefire reports")
    prop = xml.parse(sorted(reports)[0]).find('.//property[@name="java.class.path"]')
    paths = [Path(p).resolve(strict=True) for p in prop.get("value").split(os.pathsep) if p]
    if paths[:2] != [target / "test-classes", target / "classes"]:
        raise ValueError("MBDC classpath does not refer to this checkout")
    if any(p.suffix != ".jar" for p in paths[2:]):
        raise ValueError("Unexpected dependency on MBDC classpath")
    return os.pathsep.join(p.as_posix() for p in [compiled, *paths])


def run():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("mbdc", type=Path)
    parser.add_argument("output", type=Path)
    parser.add_argument("modes", choices=list(MODES), nargs="+")
    args = parser.parse_args()
    mbdc = args.mbdc.resolve(strict=True)
    if not (mbdc / "src/test/java/com/marketdata/dhan/PackagedSessions.java").is_file():
        raise ValueError("Expected the checked MBDC source tree")
    jdk = Path(os.environ["JAVA_HOME"]) / "bin"
    # Discard normal deployment variables including secrets and JAVA_TOOL_OPTIONS.
    env = {k: v for k, v in os.environ.items() if k.upper() in {
        "JAVA_HOME", "PATH", "TEMP", "TMP", "HOME", "USERPROFILE", "SYSTEMROOT",
        "HOMEDRIVE", "HOMEPATH", "COMSPEC", "WINDIR", "PROGRAMDATA", "LOCALAPPDATA",
        "SYSTEMDRIVE", "APPDATA", "PROGRAMFILES", "PUBLIC"
    }}
    output = args.output.resolve()
    output.mkdir(parents=True)
    print("BSS SHA256", hashlib.sha256(JAR.read_bytes()).hexdigest(), flush=True)
    with tempfile.TemporaryDirectory() as folder:
        compiled = Path(folder)
        cp = compiled / "classpath.args"
        cp.write_text('-classpath "' + classpath(mbdc, compiled) + '"\n', encoding="utf8")
        subprocess.run([jdk / "javac", "-encoding", "UTF-8", "-J-Xmx192m", "-d", compiled,
                        "@" + str(cp), *sorted((HERE / "cross").glob("*.java"))],
                       cwd=mbdc, env=env, check=True)
        for mode in args.modes:
            data = output / mode
            data.mkdir()
            cmd = [jdk / "java", "-Xmx348m", "-XX:ActiveProcessorCount=2", "-Dapi.version=1.44",
                   "-Duser.timezone=UTC", "-Djava.net.preferIPv4Stack=true", "-Dphase9.bss=" + str(JAR),
                   "-Dcase.reason=" + ("805" if mode == "capacity" else "806"), "@" + str(cp),
                   "com.marketdata." + MODES[mode], data]
            with (data / "driver.log").open("xb") as stream:
                subprocess.run(cmd, cwd=mbdc, env=env, stdout=stream, stderr=subprocess.STDOUT, check=True)
            print(mode, "PASS", flush=True)


if __name__ == "__main__":
    run()
