"""Code-free protected store inspection. No workflow loader or executor."""
import argparse
import json
from pathlib import Path

from ._durable import SQLiteStore
from ._inspection import InspectionLimits


def main(argv=None, *, inspection=InspectionLimits()):
    """Deployment may supply stricter limits. CLI flags can only narrow them."""
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--store", type=Path, required=True)
    p.add_argument("--page-ceiling", type=int, default=inspection.page_ceiling)
    p.add_argument("--payload-bytes", type=int, default=inspection.payload_bytes)
    commands = p.add_subparsers(dest="command", required=True)
    for name in ("runs", "status", "events", "payload", "history", "plan", "plan-history", "cases"):
        command = commands.add_parser(name)
        if name != "runs":
            command.add_argument("run_id")
        if name in {"runs", "events", "history", "plan-history", "cases"}:
            command.add_argument("--page", action="store_true", help="show count and continuation cursor")
            command.add_argument("--cursor")
            command.add_argument("--limit", type=int)
        if name in {"events", "history"}:
            command.add_argument("--after", type=int)
        if name in {"history", "plan-history"}:
            command.add_argument("--include-payload", action="store_true",
                                 help="include protected contents in a page")
    args = p.parse_args(argv)
    if not args.store.is_file():
        p.error("existing protected store required")
    if (not 1 <= args.page_ceiling <= inspection.page_ceiling
            or args.payload_bytes is not None and (args.payload_bytes < 0
                or inspection.payload_bytes is not None and args.payload_bytes > inspection.payload_bytes)):
        p.error("inspection limits exceed configured bounds")
    limits = InspectionLimits(min(inspection.page_size, args.page_ceiling),
                              args.page_ceiling, args.payload_bytes)
    s = SQLiteStore(args.store, create=False, inspection=limits)
    if args.command == "status":
        result = s.inspect(args.run_id)
    elif args.command == "plan":
        result = s.inspect_plan(args.run_id)
    elif args.command == "payload":
        result = s.payload(args.run_id)
    elif (args.command == "cases" or args.page or args.cursor is not None
          or args.command in {"runs", "plan-history"} and args.limit is not None):
        if getattr(args, "after", None) is not None:
            p.error("--after is not a snapshot cursor")
        result = s.page(args.command, getattr(args, "run_id", None),
                        limit=args.limit, cursor=args.cursor,
                        include_payload=getattr(args, "include_payload", False))
    elif getattr(args, "include_payload", False):
        p.error("use --include-payload with --page")
    elif args.command == "runs":
        result = s.runs()
    elif args.command == "events":
        result = s.events(args.run_id, after=0 if args.after is None else args.after, limit=args.limit)
    elif args.command == "history":
        result = s.history(args.run_id, after=-1 if args.after is None else args.after, limit=args.limit)
    else:
        result = s.plan_history(args.run_id)
    print(json.dumps(result, indent=2, ensure_ascii=False))


if __name__ == "__main__":
    main()
