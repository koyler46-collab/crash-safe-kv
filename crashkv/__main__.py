import argparse
import json
import sys

from .store import BusyError, CorruptionError, Store


def main(argv=None):
    parser = argparse.ArgumentParser(description="Local key-value database")
    parser.add_argument("--db", required=True, help="Database directory")
    commands = parser.add_subparsers(dest="command", required=True)

    put = commands.add_parser("put", help="Set a key")
    put.add_argument("key")
    put.add_argument("value")
    for command, description in (("get", "Read a key"), ("delete", "Remove a key")):
        commands.add_parser(command, help=description).add_argument("key")
    commands.add_parser("scan", help="List sorted key-value pairs").add_argument(
        "prefix", nargs="?", default=""
    )
    commands.add_parser("compact", help="Remove superseded log records")

    args = parser.parse_args(argv)
    try:
        with Store(args.db) as store:
            if args.command == "put":
                store.put(args.key, args.value)
                result = {"ok": True}
            elif args.command == "get":
                result = store.get(args.key)
            elif args.command == "delete":
                result = store.delete(args.key)
            elif args.command == "scan":
                result = store.scan(args.prefix)
            else:
                store.compact()
                result = {"ok": True}
        print(json.dumps(result))
        return 0
    except (BusyError, CorruptionError, OSError, ValueError) as error:
        print(f"crashkv: {error}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
