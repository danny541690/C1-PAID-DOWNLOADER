"""Single existing-Hub entry point. No credential setup or self dispatch."""
import argparse
import hashlib
import json
import sys
from pathlib import Path


def verify_release(path):
    manifest = Path(path).resolve(); root = manifest.parent.parent
    x = json.loads(manifest.read_text(encoding='utf-8'))
    if x.get('schema') != 1 or x.get('algorithm') != 'sha256' or not x.get('files'):
        raise ValueError('INVALID_RELEASE_MANIFEST')
    for name, expected in x['files'].items():
        p = root / name
        if (p.is_symlink() or not p.is_file() or root not in p.resolve().parents or
                hashlib.sha256(p.read_bytes()).hexdigest() != expected):
            raise ValueError('RELEASE_FILE_CHANGED')
    allowed = {'.py', '.json', '.yaml', '.yml', '.csv', '.txt', '.toml'}
    actual = set()
    for folder in x['roots']:
        for p in (root / folder).rglob('*'):
            if p.is_symlink():
                raise ValueError('RELEASE_SYMLINK')
            rel = p.relative_to(root)
            if (p.is_file() and (p.suffix in allowed or p.name == 'AGENTS.md') and '__pycache__' not in rel.parts
                    and 'tests' not in rel.parts and not p.name.startswith('test_')
                    and p != manifest):
                actual.add(rel.as_posix())
    if actual != set(x['files']):
        raise ValueError('RELEASE_UNLISTED_RUNTIME_FILE')
    return {'release': x.get('release'), 'files_verified': len(actual)}


def main():
    parser = argparse.ArgumentParser(prog='bronze_auto')
    parser.add_argument('--config', default=str(Path(__file__).with_name('config.json')))
    commands = parser.add_subparsers(dest='command', required=True)
    verify = commands.add_parser('verify-release')
    verify.add_argument('--manifest', default='bronze_auto/release.json')
    tick = commands.add_parser('tick')
    tick.add_argument('--minutes', type=int, default=240)
    tick.add_argument('--stage', type=int, default=1)
    iv = commands.add_parser('investment')
    iv.add_argument('mode', choices=('plan','sample','continue'))
    for tag in ('snapshot','cache','state'):
        iv.add_argument('--'+tag)
    iv.add_argument('--workers',type=int,choices=range(1,5),default=3)
    iv.add_argument('--seconds',type=int,default=480)
    commands.add_parser('catalog')
    commands.add_parser('test1-inventory')
    trace = commands.add_parser('trace')
    trace.add_argument('--manifests', required=True)
    trace.add_argument('--id', required=True)
    t = commands.add_parser('test1')
    t.add_argument('mode',choices=('bootstrap','maintain','repair'))
    t.add_argument('--state',required=True)
    t.add_argument('--recheck', action='store_true')
    t.add_argument('--workers',type=int,choices=range(1,5),default=4)
    for name in ('index','sha256','root','cache','manifest','folder','day','previous','previous-sha'):
        t.add_argument('--'+name)
    args = parser.parse_args()
    if args.command == 'verify-release':
        result = verify_release(args.manifest)
    elif args.command == 'investment':
        verify_release('bronze_auto/release.json')
        from test1.bootstrap import driver
        result = driver(args)
    elif args.command == 'tick':
        from .runtime import production_tick
        result = production_tick(json.loads(Path(args.config).read_text()), args.minutes, args.stage)
    elif args.command == 'test1':
        verify_release('bronze_auto/release.json')
        from test1.integration import run
        result = run(args)
    elif args.command == 'test1-inventory':
        verify_release('bronze_auto/release.json')
        from test1.catalog import inventory
        result = inventory()
    elif args.command == 'catalog':
        from .runtime import existing_drive
        existing_drive()  # Load the existing module; no OAuth/network request.
        from .sources import default_specs
        result = default_specs(include_catalog=True)
    elif args.command == 'trace':
        from .lineage import trace
        result = trace(json.loads(Path(args.manifests).read_text()), args.id)
    print(json.dumps(result, ensure_ascii=False, indent=2))


if __name__ == '__main__':
    try:
        main()
    except Exception as exc:
        # Keep credentials, private file IDs and server bodies out of Actions logs.
        from .diagnostics import diagnostic
        from .journal import IntegrityError, StaleWriter, WriteConflict
        detail = diagnostic(exc, 'HUB')
        detail['level'] = 'L4' if isinstance(exc, (IntegrityError, StaleWriter, WriteConflict)) else 'UNCLASSIFIED'
        print('HOLD: ' + type(exc).__name__, file=sys.stderr)
        print(json.dumps(detail, ensure_ascii=True), file=sys.stderr)
        raise SystemExit(2)
