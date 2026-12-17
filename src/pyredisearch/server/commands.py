"""Commands are synchronous. Socket handling and durability waits are separate."""

from dataclasses import dataclass

from pyredisearch.protocol.resp import OK, PONG, Request, bulk, error


@dataclass(slots=True, eq=False)
class Session:
    closing: bool = False


class Database:
    def execute(self, client: Session, request: Request) -> bytes:
        cmd, *args = request
        cmd = cmd.upper()
        match cmd, args:
            case b"PING", []:
                return PONG
            case b"PING" | b"ECHO", [message]:
                return bulk(message)
            case b"QUIT", []:
                client.closing = True
                return OK
            case b"CLIENT", [sub, _, _] if sub.upper() == b"SETINFO":
                return OK
            case b"SELECT", [b"0"]:
                return OK
        return error("ERR unknown command or wrong number of arguments")
