"""Local validator net with Prometheus exporters, for dashboard work and benchmarks.

Boots N validators (optionally on a pre-generated bench state, see bench-state-gen /
DESIGN.md), plus M dedicated collator nodes, optionally spamming presigned jetton
transfers. See doc/local-net-dashboards.md.

Run from the repo root:
  uv run --project test/tontester python benchmark/run_local_net.py --state .../manifest.json --rate 0
  uv run --project test/tontester python benchmark/run_local_net.py --validators 1 --collators 1
"""

import argparse
import asyncio
import json
import logging
import shutil
import sys
from pathlib import Path

from tontester.install import Install
from tontester.network import Network, StartOptions
from tontester.zerostate import ExternalBasechainState, SimplexConsensusConfig

l = logging.getLogger("local-net")
FULL_SHARD = -(2**63)


def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--repo", type=Path, default=Path(__file__).resolve().parent.parent)
    p.add_argument("--build", type=Path, default=None, help="build dir (default: <repo>/cmake-build-relwithdebinfo)")
    p.add_argument("--state", type=Path, default=None, help="manifest.json of a generated bench state")
    p.add_argument("--net-dir", type=Path, required=True, help="working dir for the net (recreated!)")
    p.add_argument("--validators", type=int, default=8)
    p.add_argument("--collators", type=int, default=0, help="dedicated collator nodes (not validators)")
    p.add_argument("--shard-validators", type=int, default=8, help="shard validator group size")
    p.add_argument("--valgroup-lifetime", type=int, default=250,
                   help="catchain lifetime; collator registry entries are picked up on its boundaries")
    p.add_argument("--rate", type=float, default=0.0, help="external messages per second; 0 = idle")
    p.add_argument("--chunk-s", type=int, default=600, help="seconds per spam chunk")
    p.add_argument("--target-ms", type=int, default=400)
    p.add_argument("--min-block-interval-ms", type=int, default=300)
    p.add_argument("--mc-protocol", type=int, default=0, help="MC Simplex protocol version (mainnet: 0)")
    p.add_argument("--shard-protocol", type=int, default=1, help="shard Simplex protocol version (mainnet: 1)")
    p.add_argument("--exporter-base", type=int, default=9101, help="first Prometheus exporter port")
    p.add_argument("--port-base", type=int, default=2000, help="first ADNL/liteserver/console port")
    p.add_argument("--verbosity", type=int, default=1, help="validator-engine verbosity (3 shows delegation)")
    return p.parse_args()


async def run_cmd(cmd: list[str]) -> int:
    proc = await asyncio.create_subprocess_exec(*cmd)
    return await proc.wait()


async def main() -> int:
    args = parse_args()
    build = args.build or args.repo / "cmake-build-relwithdebinfo"

    install = Install(build, args.repo)
    install.tonlibjson.client_set_verbosity_level(1)

    if args.net_dir.exists():
        shutil.rmtree(args.net_dir)
    args.net_dir.mkdir(parents=True)

    async with Network(install, args.net_dir, port_base=args.port_base) as network:
        config = network.config
        config.split = 0
        config.monitor_min_split = 0
        config.shard_validators = args.shard_validators
        config.mc_valgroup_lifetime = args.valgroup_lifetime
        config.shard_valgroup_lifetime = args.valgroup_lifetime
        simplex = lambda version: SimplexConsensusConfig(
            target_block_rate_ms=args.target_ms,
            min_block_interval_ms=args.min_block_interval_ms,
            protocol_version=version,
        )
        config.mc_consensus = simplex(args.mc_protocol)
        config.shard_consensus = simplex(args.shard_protocol)
        # Delegated collation needs the on-chain registry; without collators, leaving it out keeps
        # this net's zerostate identical to every other tontester net's.
        config.validator_registry = args.collators > 0
        if args.state is not None:
            network.external_basechain = ExternalBasechainState.from_manifest(args.state)

        dht = network.create_dht_node()
        nodes = []
        for i in range(args.validators):
            node = network.create_full_node()
            node.make_initial_validator()
            node.announce_to(dht)
            nodes.append(node)

        collators = []
        for i in range(args.collators):
            node = network.create_full_node()
            node.announce_to(dht)
            collators.append(node)
        collator_ids = [node.make_collator() for node in collators]
        if collator_ids:
            for node in nodes:
                # disable_self_collate makes shard blocks proof that collation was delegated.
                node.set_collators_list(collator_ids, disable_self_collate=True)

        if args.state is not None:
            celldb_src = args.state.parent / "celldb"
            for node in nodes + collators:
                rc = await run_cmd([
                    str(build / "benchmark/bench-state-gen"), "checkpoint",
                    "--src", str(celldb_src), "--dst", str(node.directory / "celldb"),
                ])
                if rc != 0:
                    raise RuntimeError("celldb checkpoint failed")

        await dht.run()
        for i, node in enumerate(nodes + collators):
            await node.run(StartOptions(
                args=("--disable-state-serializer",
                      "--exporter-address", f"127.0.0.1:{args.exporter_base + i}"),
                verbosity=args.verbosity,
            ))
        l.info("waiting for wc0 seqno >= 3")
        async with asyncio.timeout(600):
            _ = await network.wait_block(workchain=0, shard=FULL_SHARD, seqno=3)

        if args.rate <= 0:
            l.info("idle mode: no load, keeping the net alive")
            while True:
                await asyncio.sleep(60)

        assert args.state is not None, "--rate needs --state (the spammer needs its wallet pool)"
        total_wallets = json.load(open(args.state))["num_v5"]
        endpoint = nodes[0].liteserver_endpoint()
        spam_dir = args.net_dir / "spam"
        spam_dir.mkdir(exist_ok=True)
        offset, chunk = 0, 0
        per_chunk = int(args.rate * (args.chunk_s + 5)) + 100
        while offset + per_chunk <= total_wallets:
            chunk += 1
            out = spam_dir / f"chunk-{chunk:03d}.json"
            l.info("chunk %d: offset=%d rate=%s for %ss", chunk, offset, args.rate, args.chunk_s)
            rc = await run_cmd([
                str(build / "benchmark/bench-spam"),
                "--manifest", str(args.state),
                "--contracts-dir", str(args.repo / "benchmark/contracts"),
                "--liteserver", f"{endpoint.host}:{endpoint.port}",
                "--liteserver-pubkey-b64", endpoint.pubkey_b64,
                "--rate", str(args.rate),
                "--duration", str(args.chunk_s),
                "--warmup", "5",
                "--wallet-offset", str(offset),
                "--track-sample", "0.02",
                "--out", str(out),
            ])
            if rc != 0:
                l.warning("chunk %d exited rc=%d; pausing 30s", chunk, rc)
                await asyncio.sleep(30)
            offset += per_chunk
        l.info("wallet pool exhausted after %d chunks; net stays up", chunk)
        while True:
            await asyncio.sleep(60)


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="[%(levelname)s][%(asctime)s] %(message)s")
    sys.exit(asyncio.run(main()))
