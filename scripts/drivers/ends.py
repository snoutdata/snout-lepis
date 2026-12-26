"""Between a driver and a plain Postgres: what the driver puts into the batch that ends a transaction.

Lepis ends a transaction on several servers itself, so whatever comes with the COMMIT needs a case of its own:
pgJDBC closes the portal it read from there, and 0.1.40 refused that. What is not in KNOWN is said as NEW, and
it-drivers.sh fails: add it to tests/cluster_portal.rs, then here.

   ends.py <listen port> <host> <port>
"""
import asyncio, re, struct, sys

# After the last Flush, since what came before it has run by then.
KNOWN = {
    "Q(end)",
    "P(end) B(end) D(portal) E S",
    "P(end, named) B(end, named) D(portal) E S",
    "P(end, named) B(end, named) E S",
    "B(end, named) E S",
    "Close(portal) P(end, named) B(end, named) E S",
    "Close(portal) B(end, named) E S",
}
END = re.compile(r"\s*(commit|rollback|end|abort)\b(?!\s+(to|prepared)\b)", re.I)
LISTEN, HOST, PORT = int(sys.argv[1]), sys.argv[2], int(sys.argv[3])
told = set()


def text(b, at=0):
    return b[at : b.index(0, at)].decode()


class Batch:
    def __init__(self):
        self.statements, self.now, self.ends = {}, [], False

    def saw(self, tag, body):
        kind = lambda sql: "end" if END.match(sql) else "other"
        of = {b"S": "statement", b"P": "portal"}
        said = tag
        if tag == "Q":
            kinds = [kind(s) for s in text(body).split(";") if s.strip()]
            said = f"Q({'; '.join(kinds)})"
            self.ends |= "end" in kinds
        elif tag == "P":
            name = text(body)
            self.statements[name] = text(body, len(name) + 1)
            said = f"P({kind(self.statements[name])}{', named' if name else ''})"
        elif tag == "B":
            portal = text(body)
            name = text(body, len(portal) + 1)
            what = kind(self.statements.get(name, ""))
            said = f"B({what}{', named' if name else ''})"
            self.ends |= what == "end"
        elif tag == "C":
            said = f"Close({of[body[:1]]})"
        elif tag == "D":
            said = f"D({of[body[:1]]})"
        if tag == "H":
            self.now = []
            return
        self.now.append(said)
        if tag in "QS":
            line = " ".join(self.now)
            if self.ends and line not in told:
                told.add(line)
                print("known" if line in KNOWN else "NEW", line, flush=True)
            self.now, self.ends = [], False


async def client(r, w):
    sr, sw = await asyncio.open_connection(HOST, PORT)

    async def back():
        try:
            while b := await sr.read(65536):
                w.write(b)
                await w.drain()
        except OSError:
            pass
        w.close()

    answers, batch = asyncio.ensure_future(back()), Batch()
    try:
        while True:
            size = await r.readexactly(4)
            body = await r.readexactly(struct.unpack("!i", size)[0] - 4)
            # TLS and GSS are asked for first.
            if struct.unpack("!i", body[:4])[0] not in (80877103, 80877104):
                sw.write(size + body)
                break
            w.write(b"N")
        while True:
            head = await r.readexactly(5)
            body = await r.readexactly(struct.unpack("!i", head[1:])[0] - 4)
            tag = head[:1].decode()
            if tag in "QPBCDEHS":
                batch.saw(tag, body)
            sw.write(head + body)
            await sw.drain()
    except (asyncio.IncompleteReadError, OSError):
        pass
    sw.close()
    await answers


async def main():
    async with await asyncio.start_server(client, "0.0.0.0", LISTEN) as s:
        print("listening", flush=True)
        await s.serve_forever()


asyncio.run(main())
