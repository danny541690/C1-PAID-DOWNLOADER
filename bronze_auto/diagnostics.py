"""Structured traceback without argument values, locals, URLs or response text."""
import os
import traceback
from pathlib import Path

FIELDS = frozenset(('workers daily_enabled history_enabled repair_enabled task status '
    'response pending_ref captures active_attempt phase request provider dataset period '
    'period_start period_end schema unit scope session frequency market api_mode '
    'operation_id task_key sha256 receipt id version headers body name key').split())


def diagnostic(exc, stage):
    chain = []
    seen = set()
    while exc is not None and id(exc) not in seen:
        seen.add(id(exc))
        frames = [dict(file=Path(f.filename).name, function=f.name, line=f.lineno)
                  for f in traceback.extract_tb(exc.__traceback__)]
        item = dict(error=type(exc).__name__, frames=frames)
        if isinstance(exc, KeyError):
            key = exc.args[0] if exc.args else None
            item['field'] = key if isinstance(key, str) and key in FIELDS else '[masked]'
        chain.append(item)
        exc = exc.__cause__ or (None if exc.__suppress_context__ else exc.__context__)
    return dict(stage=stage, exceptions=chain, run=os.getenv('GITHUB_RUN_ID'),
                attempt=os.getenv('GITHUB_RUN_ATTEMPT'), revision=os.getenv('BRONZE_WORKER_SHA'))
